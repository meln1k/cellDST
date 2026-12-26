#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["moto[server,s3]==5.2.6"]
# ///
"""Exercise upstream denoland/celld#295 on two real servers and local S3.

Build celld first, install esbuild on PATH, then run:
  uv run crates/celld/tests/aes_kw_s3.py --binary target/debug/celld
Add --without-fix PATH to check a binary without AES-KW too.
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


# The issue's reproduction, as workerd and Node answer it. The issue also
# exports a generated AES-KW key as a JWK, which celld does not do for any
# secret key, so that case is left out here.
EXPECTED = {
    'wrap 4.1': '1fa68b0a8112b447aef34bd8fb5a7b829d3e862371d2cfe5',
    'unwrap 4.1': '00112233445566778899aabbccddeeff',
    'wrap 4.6': '28c9f404c4b810f4cbccb35cfb87f8263f5786e2d80ed326cbc7f0e71a99f43bfb988b9b7a02dd21',
    'unwrap 4.6': '00112233445566778899aabbccddeeff000102030405060708090a0b0c0d0e0f',
    'oauth-provider round trip': 'wrapped 40 bytes, unwrapped key matches: true',
    'unwrap with wrong KEK': 'OperationError: AES-KW key unwrapping failed.',
}
WORKER = """
import { DurableObject } from 'cloudflare:workers';
const s = crypto.subtle;
const hex = (h) => Uint8Array.from(h.match(/../g), (b) => parseInt(b, 16));
const toHex = (buf) =>
  [...new Uint8Array(buf)].map((b) => b.toString(16).padStart(2, '0')).join('');
const KW = { name: 'AES-KW' };
const vectors = {
  '4.1': {
    kek: '000102030405060708090a0b0c0d0e0f',
    key: '00112233445566778899aabbccddeeff',
    wrapped: '1fa68b0a8112b447aef34bd8fb5a7b829d3e862371d2cfe5',
  },
  '4.6': {
    kek: '000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f',
    key: '00112233445566778899aabbccddeeff000102030405060708090a0b0c0d0e0f',
    wrapped: '28c9f404c4b810f4cbccb35cfb87f8263f5786e2d80ed326cbc7f0e71a99f43bfb988b9b7a02dd21',
  },
};
async function step(fn) {
  try { return await fn(); } catch (e) { return `${e.name}: ${e.message}`; }
}
async function issue() {
  const out = {};
  for (const [name, v] of Object.entries(vectors)) {
    out[`wrap ${name}`] = await step(async () => {
      const kek = await s.importKey('raw', hex(v.kek), KW, false, ['wrapKey']);
      const key = await s.importKey('raw', hex(v.key), { name: 'AES-GCM' }, true, ['encrypt']);
      return toHex(await s.wrapKey('raw', key, kek, KW));
    });
    out[`unwrap ${name}`] = await step(async () => {
      const kek = await s.importKey('raw', hex(v.kek), KW, false, ['unwrapKey']);
      const key = await s.unwrapKey('raw', hex(v.wrapped), kek, KW,
        { name: 'AES-GCM' }, true, ['decrypt']);
      return toHex(await s.exportKey('raw', key));
    });
  }
  out['oauth-provider round trip'] = await step(async () => {
    const kek = await tokenKek('token');
    const grantKey = await s.generateKey({ name: 'AES-GCM', length: 256 }, true, ['encrypt', 'decrypt']);
    const wrapped = await s.wrapKey('raw', grantKey, kek, KW);
    const unwrapped = await s.unwrapKey('raw', wrapped, kek, KW,
      { name: 'AES-GCM' }, true, ['encrypt', 'decrypt']);
    const same = toHex(await s.exportKey('raw', unwrapped)) === toHex(await s.exportKey('raw', grantKey));
    return `wrapped ${wrapped.byteLength} bytes, unwrapped key matches: ${same}`;
  });
  out['unwrap with wrong KEK'] = await step(async () => {
    const kek = await s.importKey('raw', new Uint8Array(16), KW, false, ['unwrapKey']);
    await s.unwrapKey('raw', hex(vectors['4.1'].wrapped), kek, KW,
      { name: 'AES-GCM' }, true, ['decrypt']);
    return 'unwrapped (unexpected)';
  });
  return out;
}
// What @cloudflare/workers-oauth-provider 0.8.1 does: an HMAC of the token
// is the KEK for the grant's AES-GCM key.
async function tokenKek(token) {
  const hmacKey = await s.importKey('raw', new Uint8Array(32).fill(7),
    { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
  const derived = await s.sign('HMAC', hmacKey, new TextEncoder().encode(token));
  return s.importKey('raw', derived, KW, false, ['wrapKey', 'unwrapKey']);
}
// A grant as the provider stores it: the props encrypted under a fresh key,
// and only that key's AES-KW wrapping beside them.
export class Grants extends DurableObject {
  async fetch(request) {
    const kek = await tokenKek('token');
    if (new URL(request.url).pathname === '/grant') {
      const grantKey = await s.generateKey({ name: 'AES-GCM', length: 256 }, true, ['encrypt']);
      const iv = crypto.getRandomValues(new Uint8Array(12));
      const props = await s.encrypt({ name: 'AES-GCM', iv }, grantKey,
        new TextEncoder().encode('user=alice'));
      const wrapped = await s.wrapKey('raw', grantKey, kek, KW);
      await this.ctx.storage.put('grant',
        { wrapped: toHex(wrapped), iv: toHex(iv), props: toHex(props) });
      return new Response(`stored ${wrapped.byteLength}`);
    }
    const grant = await this.ctx.storage.get('grant');
    const grantKey = await s.unwrapKey('raw', hex(grant.wrapped), kek, KW,
      { name: 'AES-GCM' }, false, ['decrypt']);
    const props = await s.decrypt({ name: 'AES-GCM', iv: hex(grant.iv) }, grantKey,
      hex(grant.props));
    return new Response(new TextDecoder().decode(props));
  }
}
export default {
  async fetch(request, env) {
    try {
      const path = new URL(request.url).pathname;
      if (path === '/grant' || path === '/redeem') {
        return await env.GRANTS.getByName('one').fetch(request);
      }
      return Response.json(await issue());
    } catch (e) {
      return new Response(`${e.code ?? e.name}: ${e.message}`,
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
        'name': 'aes-kw-s3', 'main': 'worker.js', 'compatibility_date': '2026-08-01',
        'durable_objects': {'bindings': [{'name': 'GRANTS', 'class_name': 'Grants'}]},
        'migrations': [{'tag': 'v1', 'new_sqlite_classes': ['Grants']}],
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

    def durable(url, path):
        # The crashed owner's lease can still be live. Retry only a routing
        # refusal, never a timeout or a failed handler that may have written.
        deadline = time.monotonic() + 60
        while True:
            status, body = request(url + path)
            if status != 503 or not body.startswith('owner_unreachable:'):
                return status, body
            assert time.monotonic() < deadline, (status, body)
            time.sleep(0.2)

    with contextlib.ExitStack() as stack:
        urls = nodes(stack, 'first')
        for index, url in enumerate(urls):
            status, body = request(url + '/')
            assert status == 200, (status, body)
            answers = json.loads(body)
            if fixed:
                assert answers == EXPECTED, answers
            else:
                assert all(value.startswith('NotSupportedError: unsupported key import')
                           for value in answers.values()), answers
            print(f'{bucket}: node {index}: {json.dumps(answers)}', flush=True)
        status, body = durable(urls[0], '/grant')
        if not fixed:
            assert status == 500 and 'NotSupportedError: unsupported key import' in body, (status, body)
            print(f'{bucket}: grant through node 0: HTTP {status} {body}', flush=True)
            return
        assert (status, body) == (200, 'stored 40'), (status, body)
        print('fixed: grant key wrapped and stored through node 0', flush=True)
        status, body = durable(urls[1], '/redeem')
        assert (status, body) == (200, 'user=alice'), (status, body)
        print('fixed: grant key unwrapped through node 1: user=alice', flush=True)
        keys = [obj['Key'] for obj in s3.list_objects_v2(Bucket=bucket).get('Contents', [])]
        assert any(key.startswith('cells/') and '.ltx' in key for key in keys), keys
        print('fixed: durable LTX objects confirmed in S3', flush=True)
    # Both nodes have been killed, not drained. New paths hold no local state.
    with contextlib.ExitStack() as stack:
        urls = nodes(stack, 'fresh')
        status, body = durable(urls[1], '/redeem')
        assert (status, body) == (200, 'user=alice'), (status, body)
        print('fixed: both nodes lost; fresh local state unwrapped the grant from S3', flush=True)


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
    with tempfile.TemporaryDirectory(prefix='aes-kw-s3-') as temporary:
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
    print('PASS: normal celld servers, HTTP S3, RFC 3394 vectors, two-node wrap and unwrap, cold recovery')


if __name__ == '__main__':
    main()
