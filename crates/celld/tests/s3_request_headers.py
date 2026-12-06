#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["boto3>=1.35,<2"]
# ///
"""Test real production listeners and S3 durability, without `celld dev`.

Start a disposable local S3 server in another terminal:
  uvx --from 'moto[server]==5.1.18' moto_server -H 127.0.0.1 -p 19000

Then, with dummy credentials for that local server, run:
  AWS_ACCESS_KEY_ID=testing AWS_SECRET_ACCESS_KEY=testing uv run \
    crates/celld/tests/s3_request_headers.py --endpoint http://127.0.0.1:19000

Requires esbuild on PATH. Creates and removes its own bucket. --expect-dropped
is a negative control for a binary built without the fix, not a passing mode
for the fixed binary. Both nodes run with bucket durability; a fresh process
with an empty disk must recover the shared Durable Object from S3.
"""

import argparse
from contextlib import ExitStack
import http.client
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import uuid

import boto3


WORKER = """
function echo(request, count = null) {
  return Response.json({ cookie: request.headers.get('cookie'),
    probe: request.headers.get('x-probe'), count });
}
export class Probe {
  constructor(state) { this.state = state; }
  async fetch(request) {
    const count = ((await this.state.storage.get('count')) ?? 0) + 1;
    await this.state.storage.put('count', count);
    return echo(request, count);
  }
}
export default {
  fetch(request, env) {
    if (new URL(request.url).pathname === '/cell') {
      return env.PROBE.get(env.PROBE.idFromName('shared')).fetch(request);
    }
    return echo(request);
  }
};
"""


def request(port, path, headers=b'Connection: close\r\n'):
    with socket.create_connection(('127.0.0.1', port), timeout=30) as sock:
        sock.sendall(f'GET {path} HTTP/1.1\r\nHost: localhost\r\n'.encode()
                     + headers + b'\r\n')
        response = http.client.HTTPResponse(sock)
        response.begin()
        body = response.read()
        assert response.status == 200, (response.status, body)
        return json.loads(body)


def ports():
    # Hold all four reservations at once so they cannot name the same port.
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(4)]
        for sock in sockets:
            sock.bind(('127.0.0.1', 0))
        return [sock.getsockname()[1] for sock in sockets]


def run(args):
    binary = str(Path(args.binary).resolve())
    s3 = boto3.client('s3', endpoint_url=args.endpoint, region_name='us-east-1')
    bucket = 'header-test-' + uuid.uuid4().hex
    s3.create_bucket(Bucket=bucket)
    try:
        with tempfile.TemporaryDirectory(prefix='celld-s3-headers-') as directory:
            root = Path(directory)
            (root / 'worker.js').write_text(WORKER)
            (root / 'wrangler.jsonc').write_text(json.dumps({
                'name': 'header-probe', 'main': 'worker.js',
                'compatibility_date': '2025-01-01',
                'durable_objects': {'bindings': [{'name': 'PROBE', 'class_name': 'Probe'}]},
                'migrations': [{'tag': 'v1', 'new_sqlite_classes': ['Probe']}],
            }))
            common = ['--bucket', 's3://' + bucket, '--endpoint', args.endpoint]
            subprocess.run([binary, 'deploy', str(root), *common], check=True)
            public0, peer0, public1, peer1 = ports()
            with ExitStack() as stack:
                # Registered first, so this runs after nodes stop and log
                # handles close, but before TemporaryDirectory deletes them.
                def dump_logs_on_error(exc_type, _error, _traceback):
                    if exc_type is not None:
                        for path in sorted(root.glob('node-*.log')):
                            print(f'===== {path.name} =====', file=sys.stderr)
                            print(path.read_text(), file=sys.stderr)
                stack.push(dump_logs_on_error)

                def start(index, public, peer):
                    log = stack.enter_context(open(root / f'node-{index}.log', 'w+'))
                    env = dict(os.environ, CELLD_WATCH=str(root / f'disk-{index}'),
                               CELLD_NODE=f'header-node-{index}', CELLD_DURABILITY='bucket')
                    process = subprocess.Popen([
                        binary, *common, '--listen', f'127.0.0.1:{public}',
                        '--internal-listen', f'127.0.0.1:{peer}',
                        '--advertise', f'127.0.0.1:{peer}',
                    ], env=env, stdout=log, stderr=log)

                    def stop():
                        if process.poll() is None:
                            process.terminate()
                            try:
                                process.wait(timeout=45)
                            except subprocess.TimeoutExpired:
                                process.kill()
                                process.wait()
                    stack.callback(stop)
                    deadline = time.monotonic() + 90
                    while True:
                        try:
                            request(public, '/')
                            return stop
                        except (OSError, AssertionError):
                            if process.poll() is not None or time.monotonic() > deadline:
                                raise RuntimeError(f'node {index} failed readiness (exit={process.poll()})')
                            time.sleep(0.2)

                stop0 = start(0, public0, peer0)
                stop1 = start(1, public1, peer1)
                count = 0
                for public in [public0, public1]:
                    for path in ['/', '/cell']:
                        for transport, handshake in [
                            ('http', b'Connection: close\r\n'),
                            ('websocket', b'Connection: Upgrade, close\r\nUpgrade: websocket\r\n'
                             b'Sec-WebSocket-Version: 13\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n'),
                        ]:
                            for label, raw, cookie, probe in [
                                ('ascii', b'Cookie: a=b; s=XYZ\r\nX-Probe: plain\r\n', 'a=b; s=XYZ', 'plain'),
                                ('utf8', 'Cookie: x=café; a=b; s=XYZ\r\nX-Probe: café\r\n'.encode(),
                                 'x=café; a=b; s=XYZ', 'café'),
                                ('invalid', b'Cookie: a=b\r\nX-Probe: caf\xe9\r\n', 'a=b', 'caf\ufffd'),
                            ]:
                                result = request(public, path, handshake + raw)
                                expected_cookie = None if args.expect_dropped and label == 'utf8' else cookie
                                expected_probe = None if args.expect_dropped and label != 'ascii' else probe
                                assert result['cookie'] == expected_cookie, (transport, label, result)
                                assert result['probe'] == expected_probe, (transport, label, result)
                                if path == '/cell':
                                    count += 1
                                    assert result['count'] == count, result
                                print(json.dumps({'port': public, 'path': path, 'transport': transport,
                                                  'case': label, **result}), flush=True)
                objects = [obj['Key'] for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket)
                           for obj in page.get('Contents', [])]
                assert any(key.startswith('cells/') and '.ltx' in key for key in objects), objects
                stop0()
                stop1()
                # No local database from either original node is available.
                start(2, public0, peer0)
                restored = request(public0, '/cell', b'Connection: close\r\nCookie: restored=yes\r\n')
                assert restored['count'] == count + 1, restored
                assert restored['cookie'] == 'restored=yes', restored
                print('S3 recovery on empty disk:', json.dumps(restored), flush=True)
                print('PASS:', 'original header loss reproduced' if args.expect_dropped else 'headers preserved', flush=True)
    finally:
        for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket):
            if page.get('Contents'):
                s3.delete_objects(Bucket=bucket, Delete={'Objects': [{'Key': obj['Key']} for obj in page['Contents']]})
        s3.delete_bucket(Bucket=bucket)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', default='target/debug/celld')
    parser.add_argument('--endpoint', required=True)
    parser.add_argument('--expect-dropped', action='store_true')
    run(parser.parse_args())
