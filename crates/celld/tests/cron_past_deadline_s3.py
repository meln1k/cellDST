#!/usr/bin/env -S uv run --script
# /// script
# requires-python = ">=3.11"
# dependencies = ["moto[server,s3]==5.2.6"]
# ///
"""Upgrade a fleet whose cron cell holds an unfirable deadline, on two real servers.

Fork issue meln1k/cellDST#162. Build celld first, install esbuild on PATH,
then run:
  uv run crates/celld/tests/cron_past_deadline_s3.py \
    --armed-by OLD --binary target/debug/celld
Add --without-fix PATH to check an unfixed binary too, and --durability fleet
for fleet durability.

OLD is a celld from before #170 (such as d741e61), in which a Worker's
`Date.now` still reaches the reserved cron cell. Two OLD nodes serve a Worker
that sets `Date.now` to a day before 1970, so the cron cell arms its schedule
at a negative occurrence, which no wake entry can carry and which never fires.
That is the state an older celld can leave in a bucket.

Both nodes then restart on OLD, on the same local state, with a clean Worker
deployed. The schedule must stay silent: that shows the deadline survived the
restart and that arming at boot left it in place. Last, both restart on the
binary under test. Fixed, arming at boot replaces the deadline and the
schedule runs within a minute. Unfixed, it stays silent.

Moto supplies HTTP S3, not a real cloud service. celld uses its normal deploy,
cron cell, alarms, ownership, restart and durability paths. No dev mode or
test-only celld hooks are used. All processes and data are disposable.
"""

import contextlib
import copy
from pathlib import Path
import re
import time

from celld_s3 import main


WORKER = """
if (SKEW) Date.now = () => -86_400_000;
export default {
  fetch() { return new Response('up'); },
  scheduled(controller) { console.log('CRON-FIRED ' + controller.scheduledTime); },
};
"""
WRANGLER = {'name': 'cron-past-deadline', 'main': 'worker.js',
            'compatibility_date': '2026-08-01', 'triggers': {'crons': ['* * * * *']}}
UNPUBLISHABLE = 'armed alarm has no committed wake identity'
NOT_ARMED = 'cron schedule not armed'


def logs(fleet):
    return ''.join(log.read_text() for log in sorted(fleet.project.glob('node-*.log')))


def runs_within(fleet, seconds):
    """Restart both nodes on `fleet.binary`; return the cron runs within `seconds`."""
    with contextlib.ExitStack() as stack:
        # The same node names and local paths each time: an in-place restart.
        fleet.nodes(stack, 'node')
        deadline = time.monotonic() + seconds
        runs = []
        while time.monotonic() < deadline and not runs:
            time.sleep(1)
            runs = [int(t) for t in re.findall(r'CRON-FIRED (-?\d+)', logs(fleet))]
        assert NOT_ARMED not in logs(fleet), logs(fleet)
        return runs


def run(fleet, fixed):
    old = copy.copy(fleet)
    old.binary = fleet.args.armed_by.resolve()
    old.deploy(WORKER.replace('SKEW', 'true'), WRANGLER)
    with contextlib.ExitStack() as stack:
        old.nodes(stack, 'node')
        # Each node arms the schedule once it serves; one wins the cron cell.
        deadline = time.monotonic() + 30
        while UNPUBLISHABLE not in logs(old):
            assert time.monotonic() < deadline, logs(old)
            time.sleep(0.5)
    print(f'{fleet.bucket}: the older celld armed an alarm no wake entry can carry',
          flush=True)
    old.deploy(WORKER.replace('SKEW', 'false'), WRANGLER)
    # A whole minute after the boot arm, with room for the restarted nodes
    # to take over the cron cell's lease.
    runs = runs_within(old, 80)
    print(f'{fleet.bucket}: runs after a restart on the older celld: {runs}', flush=True)
    assert not runs, runs
    runs = runs_within(fleet, 120)
    print(f'{fleet.bucket}: runs after the upgrade: {runs}', flush=True)
    if fixed:
        assert runs and all(t > 0 and t % 60_000 == 0 for t in runs), logs(fleet)
    else:
        assert not runs, runs


if __name__ == '__main__':
    main(__doc__, run, lambda parser: parser.add_argument(
        '--armed-by', type=Path, required=True,
        help='a celld from before #170 that plants the deadline'))
    print('PASS: two real celld servers over HTTP S3; after an upgrade the cron '
          'schedule recovered from a deadline no wake entry can carry')
