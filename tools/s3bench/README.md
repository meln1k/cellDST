# s3bench: what celld costs in bucket requests

`compare.py` runs celld builds against a local S3 store behind a logging
proxy and records every bucket request they make, with write latency and
stored bytes. `report.py` prices the requests at R2 and S3 list prices. Use
it to measure a change: give it the build before and the build after, and
it runs both through the same trials, alternating which goes first.

Ported from [ryuzcorp/cello](https://github.com/ryuzcorp/cello)
`tools/s3bench` (Apache-2.0). This copy measures celld only, adds the idle
workload, and runs the store on the host network so it works where Docker
has no bridge, as in an Amp orb. Nothing here runs in CI.

## Run it

Needs Linux, Docker, Python 3.10+ with `boto3`, `esbuild` on `PATH` (for
`celld deploy`), and optimized celld binaries. A debug binary is several
times slower on the capture and SQLite paths, which shifts batching, request
counts and every latency figure.

```sh
cargo build --profile lab -p celld      # in `nix develop`, see nix/README.md
cp target/lab/celld /tmp/celld-base     # then build the change
python3 tools/s3bench/compare.py --out /tmp/s3bench \
  --bin base=/tmp/celld-base --bin change=target/lab/celld
python3 tools/s3bench/report.py /tmp/s3bench/results.jsonl
```

By default it runs every workload on one and three nodes, in fleet and
bucket posture, for two rounds: about 70 minutes per build, most of it the
idle trials. `--scenario`, `--nodes`, `--durability` and `--rounds` narrow
it, and `--env CELLD_NAME=VALUE` sets a node setting for every trial. Each
trial starts with a fresh bucket and node state; the output directory keeps
`results.jsonl` and each trial's request log, proxy log and node logs. Only
one run per machine: concurrent runs share CPU and skew latency.

| Workload | What it does | Added latency per S3 request | Reported as |
| --- | --- | --- | --- |
| `churn` | 24 cells × 4 staggered writes, 13 s idle (cells evict after 10 s), then one return write each | 100 ms | per cell, over its whole life |
| `hot` | one primed cell, 8 concurrent writers × 12 writes | 40 ms | per 1,000 writes |
| `idle` | no requests: waits `--idle-warmup-s` (60) after the fleet serves, then counts `--idle-s` (300) seconds | none | per 30-day month |

Churn and hot count only workload requests, on keys under `cells/`, `log/`
and `wake/`. The lease, capacity and deploy traffic a fleet makes whatever
it serves belongs to the idle workload, which counts every request. Write
trials poll for the deploy every second so it serves at once; the idle trial
keeps the production 30 s poll.

## Files

- `compare.py` runs the trials: one `Scenario` record per workload holds its
  proxy latency, its node settings and the function that drives it.
- `cluster.py` deploys the app and starts a fleet of celld nodes.
- `proxy.py` is a reverse proxy that logs one JSON line per S3 request and
  adds `DELAY_MS` to each.
- `count.py` classifies a proxy log by method and key family and prices it:
  Class A is PUT, POST, LIST and COPY; Class B is GET and HEAD; a single-key
  DELETE is free. A GET with `list-type=2` counts as a LIST, and a 401 or 403
  is not billed. `python3 count.py <log>` prints one log's counts.
- `stored.py` inventories stored `cells/` objects and bytes.
- `report.py` prints `results.jsonl` files as one Markdown table per workload.
- `app/` is the Worker: one SQLite Durable Object per agent, plus one hot
  object.
- `test_accounting.py` checks the classification and pricing:
  `python3 -m unittest test_accounting` from this directory.
