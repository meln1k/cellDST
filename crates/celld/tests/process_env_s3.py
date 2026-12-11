#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["moto[server,s3]==5.2.6"]
# ///
"""Exercise upstream denoland/celld#296 on two real servers and local S3.

Build celld first, install esbuild on PATH, then run:
  uv run crates/celld/tests/process_env_s3.py --binary target/debug/celld
Add --without-fix PATH to show a binary without the fix fails the same checks.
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


# The issue's probe, plus a module-scope read and a Durable Object that reads
# process.env on whichever node owns it and stores what it saw.
WORKER = """
import nodeProcess from 'node:process';
import { env as importedEnv } from 'node:process';
import { DurableObject } from 'cloudflare:workers';
const atLoad = globalThis.process.env.FROM_VARS;
const probe = (read) => {
  const value = read();
  return { type: typeof value, truthy: Boolean(value),
           value: typeof value === 'string' ? value : undefined };
};
const report = (env) => ({
  vars: probe(() => env.FROM_VARS),
  globalVars: probe(() => globalThis.process.env.FROM_VARS),
  globalKeys: Object.keys(globalThis.process.env),
  importedVars: probe(() => nodeProcess.env.FROM_VARS),
  importedUnset: probe(() => nodeProcess.env.UNSET_NAME),
  importedString: String(nodeProcess.env.FROM_VARS),
  namedEnv: probe(() => importedEnv.FROM_VARS),
  sameProcess: nodeProcess === globalThis.process,
  atLoad: probe(() => atLoad),
});
export class Seen extends DurableObject {
  async fetch() {
    const count = ((await this.ctx.storage.get('count')) ?? 0) + 1;
    await this.ctx.storage.put('count', count);
    await this.ctx.storage.put('flag', process.env.FROM_VARS);
    return Response.json({ count, flag: await this.ctx.storage.get('flag') });
  }
}
export default {
  async fetch(request, env) {
    if (new URL(request.url).pathname === '/durable')
      return env.SEEN.getByName('one').fetch(request);
    return Response.json(report(env));
  },
};
"""

SET = {'type': 'string', 'truthy': True, 'value': 'set-in-vars'}
UNSET = {'type': 'undefined', 'truthy': False}
# What `wrangler dev` answers for the same Worker (the issue's table).
EXPECTED = {
    'vars': SET, 'globalVars': SET, 'globalKeys': ['FROM_VARS'],
    'importedVars': SET, 'importedUnset': UNSET, 'importedString': 'set-in-vars',
    'namedEnv': SET, 'sameProcess': True, 'atLoad': SET,
}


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
        'name': 'env-probe', 'main': 'worker.js', 'compatibility_date': '2026-01-01',
        'compatibility_flags': ['nodejs_compat'],
        'vars': {'FROM_VARS': 'set-in-vars'},
        'durable_objects': {'bindings': [{'name': 'SEEN', 'class_name': 'Seen'}]},
        'migrations': [{'tag': 'v1', 'new_sqlite_classes': ['Seen']}],
    }))
    subprocess.run([str(binary), 'deploy', str(project), *flags], env=env, check=True)
    print(f'{bucket}: deployed bundle to S3', flush=True)

    with contextlib.ExitStack() as stack:
        urls = []
        for index in range(2):
            public, internal = port(), port()
            log = project / f'node-{index}.log'
            child = start(stack, [str(binary), *flags,
                '--listen', f'127.0.0.1:{public}',
                '--internal-listen', f'127.0.0.1:{internal}',
                '--advertise', f'127.0.0.1:{internal}'], log,
                dict(env, CELLD_NODE=f'node-{index}',
                     CELLD_WATCH=str(project / f'node-{index}')))
            ready(child, f'http://127.0.0.1:{public}/.well-known/celld/health', log)
            urls.append(f'http://127.0.0.1:{public}')
        mismatches = 0
        for index, url in enumerate(urls):
            status, body = request(url + '/')
            assert status == 200, (url, status, body)
            seen = json.loads(body)
            for key, want in EXPECTED.items():
                ok = seen[key] == want
                mismatches += not ok
                print(f'{bucket}: node {index} {key}: {json.dumps(seen[key])}'
                      f'{"" if ok else "  MISMATCH, workerd: " + json.dumps(want)}', flush=True)
        for count, url in enumerate(urls, 1):
            status, body = request(url + '/durable')
            assert status == 200, (url, status, body)
            seen = json.loads(body)
            ok = seen == {'count': count, 'flag': 'set-in-vars'}
            mismatches += not ok
            print(f'{bucket}: durable write through node {count - 1}: {body}'
                  f'{"" if ok else "  MISMATCH"}', flush=True)
        keys = [obj['Key'] for obj in s3.list_objects_v2(Bucket=bucket).get('Contents', [])]
        assert any(key.startswith('cells/') and '.ltx' in key for key in keys), keys
        print(f'{bucket}: durable LTX objects confirmed in S3', flush=True)
    if fixed:
        assert mismatches == 0, f'{mismatches} reads differ from workerd'
    else:
        assert mismatches > 0, 'the binary without the fix already matches workerd'
        print(f'{bucket}: {mismatches} reads differ from workerd, as the issue reports')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--binary', type=Path)
    parser.add_argument('--without-fix', type=Path)
    args = parser.parse_args()
    assert args.binary or args.without_fix, 'pass --binary, --without-fix, or both'
    assert shutil.which('esbuild'), 'esbuild must be on PATH'
    # Never use ambient cloud credentials or a caller's celld configuration.
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(('AWS_', 'CELLD_', 'S3_'))}
    env.update(AWS_ACCESS_KEY_ID='local-test', AWS_SECRET_ACCESS_KEY='local-test',
               AWS_DEFAULT_REGION='us-east-1', AWS_EC2_METADATA_DISABLED='true',
               CELLD_DURABILITY='bucket', CELLD_V8_HEAP_LIMIT_MB='128',
               CELLD_TOKIO_THREADS='2')
    with tempfile.TemporaryDirectory(prefix='process-env-s3-') as temporary:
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
            if args.binary:
                run(args.binary.resolve(), True, root, address, s3, env)
    if args.binary:
        print('PASS: normal celld servers, HTTP S3, two nodes, process.env matches workerd')


if __name__ == '__main__':
    main()
