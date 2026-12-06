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

import argparse
import contextlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request

import boto3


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


def port():
    with socket.socket() as listener:
        listener.bind(('127.0.0.1', 0))
        return listener.getsockname()[1]


def request(url):
    try:
        with urllib.request.urlopen(url, timeout=60) as response:
            return response.status, response.read().decode()
    except urllib.error.HTTPError as error:
        return error.code, error.read().decode()


def start(stack, argv, log, env):
    output = stack.enter_context(log.open('w+'))
    child = subprocess.Popen(argv, stdout=output, stderr=output, env=env)

    def stop():
        if child.poll() is None:
            child.kill()
        child.wait()

    stack.callback(stop)
    return child


def ready(child, url, log):
    deadline = time.monotonic() + 120
    while time.monotonic() < deadline:
        if child.poll() is not None:
            raise AssertionError(f'{url}: process exited\n{log.read_text()}')
        try:
            if request(url)[0] == 200:
                return
        except (OSError, TimeoutError):
            pass
        time.sleep(0.2)
    raise AssertionError(f'{url}: not ready\n{log.read_text()}')


def run(binary, fixed, root, endpoint, s3, env):
    bucket = 'fixed' if fixed else 'without-fix'
    s3.create_bucket(Bucket=bucket)
    flags = ['--bucket', f's3://{bucket}', '--endpoint', endpoint, '--region', 'us-east-1']
    project = root / bucket
    project.mkdir()
    (project / 'worker.js').write_text(WORKER)
    (project / 'wrangler.json').write_text(json.dumps({
        'name': 'scrypt-s3', 'main': 'worker.js', 'compatibility_date': '2026-09-08',
        'compatibility_flags': ['nodejs_compat'],
        'durable_objects': {'bindings': [{'name': 'KEYS', 'class_name': 'Keys'}]},
        'migrations': [{'tag': 'v1', 'new_sqlite_classes': ['Keys']}],
    }))
    subprocess.run([str(binary), 'deploy', str(project), *flags], env=env, check=True)
    print(f'{bucket}: deployed bundle to S3', flush=True)

    def nodes(stack, generation):
        urls = []
        for index in range(2):
            public, internal = port(), port()
            log = project / f'{generation}-{index}.log'
            child = start(stack, [str(binary), *flags,
                '--listen', f'127.0.0.1:{public}',
                '--internal-listen', f'127.0.0.1:{internal}',
                '--advertise', f'127.0.0.1:{internal}'], log,
                dict(env, CELLD_NODE=f'{generation}-{index}',
                     CELLD_WATCH=str(project / f'{generation}-{index}')))
            ready(child, f'http://127.0.0.1:{public}/.well-known/celld/health', log)
            urls.append(f'http://127.0.0.1:{public}')
        return urls

    with contextlib.ExitStack() as stack:
        urls = nodes(stack, 'first')
        for index, url in enumerate(urls):
            for path in ['/', '/sync']:
                status, body = request(url + path)
                if fixed:
                    assert (status, body) == (200, KEY), (url, path, status, body)
                else:
                    assert status == 500 and 'ERR_METHOD_NOT_IMPLEMENTED' in body, (status, body)
                print(f'{bucket}: node {index} {path}: HTTP {status} {body[:80]}', flush=True)
        if not fixed:
            return
        for count, url in enumerate(urls, 1):
            status, body = request(url + '/durable')
            assert status == 200 and json.loads(body) == {'key': KEY, 'count': count}, body
            print(f'fixed: durable write through node {count - 1}, count={count}', flush=True)
        keys = [obj['Key'] for obj in s3.list_objects_v2(Bucket=bucket).get('Contents', [])]
        assert any(key.startswith('cells/') and '.ltx' in key for key in keys), keys
        print('fixed: durable LTX objects confirmed in S3', flush=True)
    # Both nodes have been killed, not drained. New paths hold no local state.
    with contextlib.ExitStack() as stack:
        urls = nodes(stack, 'fresh')
        # The crashed owner's lease can still be live. Retry only a routing
        # refusal, never a timeout or a failed handler that may have written.
        deadline = time.monotonic() + 60
        while True:
            status, body = request(urls[1] + '/durable')
            if status != 503 or not body.startswith('owner_unreachable:'):
                break
            assert time.monotonic() < deadline, (status, body)
            time.sleep(0.2)
        assert status == 200 and json.loads(body) == {'key': KEY, 'count': 3}, body
        print('fixed: both nodes lost; fresh local state restored key and count=3 from S3', flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--without-fix', type=Path)
    args = parser.parse_args()
    assert shutil.which('esbuild'), 'esbuild must be on PATH'
    # Never use ambient cloud credentials or a caller's celld configuration.
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(('AWS_', 'CELLD_', 'S3_'))}
    env.update(AWS_ACCESS_KEY_ID='local-test', AWS_SECRET_ACCESS_KEY='local-test',
               AWS_DEFAULT_REGION='us-east-1', AWS_EC2_METADATA_DISABLED='true',
               CELLD_DURABILITY='bucket', CELLD_V8_HEAP_LIMIT_MB='128',
               CELLD_TOKIO_THREADS='2')
    with tempfile.TemporaryDirectory(prefix='scrypt-s3-') as temporary:
        root = Path(temporary)
        with contextlib.ExitStack() as stack:
            address = f'http://127.0.0.1:{port()}'
            log = root / 's3.log'
            server = start(stack, [sys.executable, '-m', 'moto.server', '-H', '127.0.0.1',
                                  '-p', address.rsplit(':', 1)[1]], log, env)
            ready(server, address, log)
            s3 = boto3.client('s3', endpoint_url=address, region_name='us-east-1',
                              aws_access_key_id='local-test', aws_secret_access_key='local-test')
            if args.without_fix:
                run(args.without_fix.resolve(), False, root, address, s3, env)
            run(args.binary.resolve(), True, root, address, s3, env)
    print('PASS: normal celld servers, HTTP S3, both APIs, two-node routing and cold recovery')


if __name__ == '__main__':
    main()
