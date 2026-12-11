#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["boto3>=1.35,<2"]
# ///
"""Test the OTLP resource on real production nodes with S3 durability.

Start a disposable local S3 server in another terminal:
  uvx --from 'moto[server]==5.1.18' moto_server -H 127.0.0.1 -p 19000

Then, with dummy credentials for that local server, run:
  AWS_ACCESS_KEY_ID=test AWS_SECRET_ACCESS_KEY=test uv run \\
    crates/celld/tests/otlp_resource_s3.py --endpoint http://127.0.0.1:19000

Requires esbuild on PATH. Creates and removes its own bucket. Two nodes with
bucket durability export to an OTLP/HTTP receiver this script runs; every
span and log batch from both nodes must carry the operator's
OTEL_RESOURCE_ATTRIBUTES, with OTEL_SERVICE_NAME winning for service.name and
celld's own version under celld.version (denoland/celld#314). --expect-bug is
a negative control for a binary built without the fix, not a passing mode for
the fixed binary.
"""

import argparse
from contextlib import ExitStack
import http.client
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import os
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import threading
import time
import uuid

import boto3


WORKER = """
export class Probe {
  constructor(state) { this.state = state; }
  async fetch(request) {
    const count = ((await this.state.storage.get('count')) ?? 0) + 1;
    await this.state.storage.put('count', count);
    console.log('cell count', count);
    return Response.json({ count });
  }
}
export default {
  fetch(request, env) {
    console.log('stateless request');
    if (new URL(request.url).pathname === '/cell') {
      return env.PROBE.get(env.PROBE.idFromName('shared')).fetch(request);
    }
    return Response.json({ count: null });
  }
};
"""

RESOURCE_ATTRIBUTES = ('service.name=overridden,service.version=abc123,'
                       'deployment.environment.name=play,team=a%2Cb%3Dc%20d')


def fields(data):
    """Decode one protobuf message into (field, value) pairs. Varint and
    fixed64 values are ints; length-delimited values are bytes."""
    out, i = [], 0

    def varint():
        nonlocal i
        shift = value = 0
        while True:
            byte = data[i]
            i += 1
            value |= (byte & 0x7f) << shift
            shift += 7
            if byte < 0x80:
                return value
    while i < len(data):
        key = varint()
        field, wire = key >> 3, key & 7
        if wire == 0:
            out.append((field, varint()))
        elif wire == 1:
            out.append((field, int.from_bytes(data[i:i + 8], 'little')))
            i += 8
        elif wire == 2:
            length = varint()
            out.append((field, data[i:i + length]))
            i += length
        else:
            raise ValueError(f'unexpected wire type {wire}')
    return out


def resources(body):
    """Export{Traces,Logs}ServiceRequest -> each Resource's attributes."""
    found = []
    for field, resource_x in fields(body):
        assert field == 1, field
        for field, resource in fields(resource_x):
            if field != 1:
                continue
            attributes = {}
            for field, kv in fields(resource):
                if field != 1:
                    continue
                kv = dict(fields(kv))
                key = kv[1].decode()
                assert key not in attributes, f'duplicate resource key {key}'
                attributes[key] = dict(fields(kv[2]))[1].decode()
            found.append(attributes)
    return found


class Receiver(BaseHTTPRequestHandler):
    batches = []  # (path, resource attributes)
    lock = threading.Lock()

    def do_POST(self):
        body = self.rfile.read(int(self.headers['content-length']))
        with self.lock:
            for attributes in resources(body):
                self.batches.append((self.path, attributes))
        self.send_response(200)
        self.send_header('content-length', '0')
        self.end_headers()

    def log_message(self, *_):
        pass


def request(port, path):
    with socket.create_connection(('127.0.0.1', port), timeout=30) as sock:
        sock.sendall(f'GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n'.encode())
        response = http.client.HTTPResponse(sock)
        response.begin()
        body = response.read()
        assert response.status == 200, (response.status, body)
        return json.loads(body)


def ports():
    # Hold all reservations at once so they cannot name the same port.
    with ExitStack() as stack:
        sockets = [stack.enter_context(socket.socket()) for _ in range(4)]
        for sock in sockets:
            sock.bind(('127.0.0.1', 0))
        return [sock.getsockname()[1] for sock in sockets]


def expected(node, attributes, expect_bug):
    if expect_bug:
        # celld before the fix: its own version as service.version and no
        # operator attributes.
        assert set(attributes) == {'service.name', 'service.version',
                                   'service.instance.id', 'celld.region'}, attributes
        assert attributes['service.version'] != 'abc123', attributes
    else:
        assert attributes['celld.version'], attributes
        assert {key: value for key, value in attributes.items()
                if key not in ('celld.version', 'celld.region')} == {
            'service.name': 'trace-probe',
            'service.version': 'abc123',
            'deployment.environment.name': 'play',
            'team': 'a,b=c d',
            'service.instance.id': node,
        }, attributes
        assert 'celld.region' in attributes, attributes
    assert attributes['service.name'] == 'trace-probe', attributes
    assert attributes['service.instance.id'] == node, attributes


def run(args):
    binary = str(Path(args.binary).resolve())
    s3 = boto3.client('s3', endpoint_url=args.endpoint, region_name='us-east-1')
    bucket = 'otlp-test-' + uuid.uuid4().hex
    s3.create_bucket(Bucket=bucket)
    receiver = ThreadingHTTPServer(('127.0.0.1', 0), Receiver)
    threading.Thread(target=receiver.serve_forever, daemon=True).start()
    try:
        with tempfile.TemporaryDirectory(prefix='celld-otlp-resource-') as directory:
            root = Path(directory)
            (root / 'worker.js').write_text(WORKER)
            (root / 'wrangler.jsonc').write_text(json.dumps({
                'name': 'otlp-probe', 'main': 'worker.js',
                'compatibility_date': '2025-01-01',
                'durable_objects': {'bindings': [{'name': 'PROBE', 'class_name': 'Probe'}]},
                'migrations': [{'tag': 'v1', 'new_sqlite_classes': ['Probe']}],
            }))
            common = ['--bucket', 's3://' + bucket, '--endpoint', args.endpoint]
            subprocess.run([binary, 'deploy', str(root), *common], check=True)
            public0, peer0, public1, peer1 = ports()
            with ExitStack() as stack:
                def dump_logs_on_error(exc_type, _error, _traceback):
                    if exc_type is not None:
                        for path in sorted(root.glob('node-*.log')):
                            print(f'===== {path.name} =====', file=sys.stderr)
                            print(path.read_text(), file=sys.stderr)
                stack.push(dump_logs_on_error)

                def start(index, public, peer):
                    log = stack.enter_context(open(root / f'node-{index}.log', 'w+'))
                    env = dict(os.environ, CELLD_WATCH=str(root / f'disk-{index}'),
                               CELLD_NODE=f'otlp-node-{index}', CELLD_DURABILITY='bucket',
                               CELLD_OTEL=f'http://127.0.0.1:{receiver.server_port}',
                               CELLD_OTEL_FLUSH_MS='300',
                               OTEL_SERVICE_NAME='trace-probe',
                               OTEL_RESOURCE_ATTRIBUTES=RESOURCE_ATTRIBUTES)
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
                            return
                        except (OSError, AssertionError):
                            if process.poll() is not None or time.monotonic() > deadline:
                                raise RuntimeError(f'node {index} failed readiness (exit={process.poll()})')
                            time.sleep(0.2)

                start(0, public0, peer0)
                start(1, public1, peer1)
                count = 0
                for public in [public0, public1]:
                    for path in ['/', '/cell']:
                        result = request(public, path)
                        if path == '/cell':
                            count += 1
                            assert result['count'] == count, result
                want = {(path, f'otlp-node-{i}') for path in ['/v1/traces', '/v1/logs'] for i in [0, 1]}
                deadline = time.monotonic() + 30
                while True:
                    with Receiver.lock:
                        seen = {(path, a.get('service.instance.id')) for path, a in Receiver.batches}
                    if want <= seen:
                        break
                    assert time.monotonic() < deadline, f'missing exports: {want - seen}'
                    time.sleep(0.2)
                objects = [obj['Key'] for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket)
                           for obj in page.get('Contents', [])]
                assert any(key.startswith('cells/') and '.ltx' in key for key in objects), objects
                with Receiver.lock:
                    batches = list(Receiver.batches)
                for path, attributes in batches:
                    print(path, json.dumps(attributes), flush=True)
                    expected(attributes['service.instance.id'], attributes, args.expect_bug)
                print(f'PASS: {len(batches)} batches from both nodes,',
                      'original resource reproduced' if args.expect_bug else 'operator resource exported',
                      flush=True)
    finally:
        receiver.shutdown()
        for page in s3.get_paginator('list_objects_v2').paginate(Bucket=bucket):
            if page.get('Contents'):
                s3.delete_objects(Bucket=bucket, Delete={'Objects': [{'Key': obj['Key']} for obj in page['Contents']]})
        s3.delete_bucket(Bucket=bucket)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', default='target/debug/celld')
    parser.add_argument('--endpoint', required=True)
    parser.add_argument('--expect-bug', action='store_true')
    run(parser.parse_args())
