"""Shared harness for the real-server S3 scripts beside it.

Each script deploys one Worker to a bucket on a disposable S3 server, Moto
unless the script brings its own, and runs it on ordinary celld nodes: no
dev mode and no test-only celld hooks. A script supplies `run(fleet, fixed)`,
and `main` calls it once for the binary under test and, with --without-fix,
once before that for an unfixed binary.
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


# Moto accepts any credentials; these name no real account.
SECRET = 'local-test'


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


def moto(stack, root, env, _args):
    """Start Moto; return the endpoint celld uses and the one the test's own
    S3 client uses, here the same."""
    address = f'http://127.0.0.1:{port()}'
    log = root / 's3.log'
    server = start(stack, [sys.executable, '-m', 'moto.server', '-H', '127.0.0.1',
                          '-p', address.rsplit(':', 1)[1]], log, env)
    ready(server, address, log)
    return address, address


def durable(url):
    """GET a Durable Object route, waiting out a crashed owner's lease.

    Retries only a routing refusal, never a timeout or a failed handler that
    may have written.
    """
    deadline = time.monotonic() + 60
    while True:
        status, body = request(url)
        if status != 503 or not body.startswith('owner_unreachable:'):
            return status, body
        assert time.monotonic() < deadline, (status, body)
        time.sleep(0.2)


class Fleet:
    """One binary's bucket, project directory and celld nodes."""

    def __init__(self, binary, fixed, root, endpoint, s3, env, args):
        """`endpoint` is the S3 endpoint celld uses; `s3` may reach the
        server another way."""
        self.binary, self.s3, self.env, self.args = binary, s3, env, args
        self.bucket = 'fixed' if fixed else 'without-fix'
        s3.create_bucket(Bucket=self.bucket)
        self.flags = ['--bucket', f's3://{self.bucket}', '--endpoint', endpoint,
                      '--region', 'us-east-1']
        self.project = root / self.bucket
        self.project.mkdir()
        # The last process started as each node, and its internal URL.
        self.children, self.internal = {}, {}

    def deploy(self, worker, wrangler):
        (self.project / 'worker.js').write_text(worker)
        (self.project / 'wrangler.json').write_text(json.dumps(wrangler))
        subprocess.run([str(self.binary), 'deploy', str(self.project), *self.flags],
                       env=self.env, check=True)
        print(f'{self.bucket}: deployed bundle to S3', flush=True)

    def nodes(self, stack, generation, count=2, env=None, only=None):
        """Start `count` nodes, or the indexes in `only`; return their public
        URLs.

        Node `index` is named `<generation>-<index>`, keeps its local state
        in `<project>/<generation>-<index>` and logs beside it, so starting
        a generation again restarts its nodes on their earlier state. `env`
        adds to every node's environment.
        """
        urls = []
        for index in (range(count) if only is None else only):
            public, internal = port(), port()
            name = f'{generation}-{index}'
            log = self.project / f'{name}.log'
            child = start(stack, [str(self.binary), *self.flags,
                '--listen', f'127.0.0.1:{public}',
                '--internal-listen', f'127.0.0.1:{internal}',
                '--advertise', f'127.0.0.1:{internal}'], log,
                dict(self.env, **(env or {}), CELLD_NODE=name,
                     CELLD_WATCH=str(self.project / name)))
            ready(child, f'http://127.0.0.1:{public}/.well-known/celld/health', log)
            self.children[name] = child
            self.internal[name] = f'http://127.0.0.1:{internal}'
            urls.append(f'http://127.0.0.1:{public}')
        return urls

    def stop(self, name, signal):
        """Send the last process started as node `name` `signal`; wait."""
        child = self.children[name]
        child.send_signal(signal)
        child.wait(timeout=120)

    def assert_durable_ltx(self):
        # Bucket durability uploads per-cell LTX; fleet durability can upload
        # the same writes as bundled node-log LTX, and does so after the ack.
        fleet = self.env['CELLD_DURABILITY'] == 'fleet'
        deadline = time.monotonic() + (15 if fleet else 0)
        while True:
            listing = self.s3.list_objects_v2(Bucket=self.bucket).get('Contents', [])
            keys = [obj['Key'] for obj in listing]
            if any((key.startswith('cells/') and '.ltx' in key)
                   or (fleet and key.startswith('log/') and key.endswith('.ltxb'))
                   for key in keys):
                break
            assert time.monotonic() < deadline, keys
            time.sleep(0.2)
        print(f'{self.bucket}: durable LTX objects confirmed in S3', flush=True)


def main(description, run, arguments=None, server=moto):
    """`arguments(parser)` adds a script's own options; `fleet.args` has them.
    `server(stack, root, env, args)` starts the S3 server, as `moto` does."""
    parser = argparse.ArgumentParser(description=description)
    if arguments:
        arguments(parser)
    parser.add_argument('--binary', type=Path, required=True)
    parser.add_argument('--without-fix', type=Path)
    parser.add_argument('--durability', choices=['bucket', 'fleet'], default='bucket')
    args = parser.parse_args()
    assert shutil.which('esbuild'), 'esbuild must be on PATH'
    # Never use ambient cloud credentials or a caller's celld configuration.
    env = {key: value for key, value in os.environ.items()
           if not key.startswith(('AWS_', 'CELLD_', 'S3_'))}
    env.update(AWS_ACCESS_KEY_ID='local-test', AWS_SECRET_ACCESS_KEY=SECRET,
               AWS_DEFAULT_REGION='us-east-1', AWS_EC2_METADATA_DISABLED='true',
               CELLD_DURABILITY=args.durability, CELLD_V8_HEAP_LIMIT_MB='128',
               CELLD_TOKIO_THREADS='2')
    with tempfile.TemporaryDirectory(prefix='celld-s3-') as temporary:
        root = Path(temporary)
        with contextlib.ExitStack() as stack:
            address, direct = server(stack, root, env, args)
            s3 = boto3.client('s3', endpoint_url=direct, region_name='us-east-1',
                              aws_access_key_id='local-test', aws_secret_access_key=SECRET)
            if args.without_fix:
                run(Fleet(args.without_fix.resolve(), False, root, address, s3, env, args), False)
            run(Fleet(args.binary.resolve(), True, root, address, s3, env, args), True)

