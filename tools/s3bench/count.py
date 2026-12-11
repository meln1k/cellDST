#!/usr/bin/env python3
"""Classify an s3bench proxy log into METHOD x key-family counts.

Ported from ryuzcorp/cello tools/s3bench (Apache-2.0).

Usage: count.py <logfile>

Key families (anything else prints verbatim under its raw prefix):
  cells/*/ltx          per-cell LTX objects (L0 uploads, snapshots, L1s)
  cells/*/own.json     per-cell ownership records
  log/*/bundle         node log bundle objects
  nodes/               node lease records
  fleet/capacity-v1.json
                       fleet capacity record
  wake/                wake waker/entries/retired records

A GET counts as LIST only when the query carries the exact parameter
list-type=2 (ListObjectsV2): the SDK issues listings as GET, but R2
prices them as Class A. A bulk delete (POST ?delete, DeleteObjects)
stays POST: R2 prices it Class A, unlike a single-key DELETE, which is
free.

Summary pricing follows R2 request pricing:
  Class A = PUT, POST, LIST, COPY
  Class B = GET, HEAD
  free    = single-key DELETE only
Authentication failures (401/403) are not billed: they stay in the raw
counts but are excluded from the class totals and shown as AUTH_FAILED.

Programmatic use: summarize(path, start=0, end=None) counts the JSONL
byte window [start, end) as a streaming iterator (no full-file copy)
and returns total/all/workload class totals plus per-family and
per-status counts. A window edge that cuts a record drops that record,
so line-boundary offsets partition exactly. A request is
workload-scoped when its key (or, for a LIST, its listed prefix)
starts with one of WORKLOAD_PREFIXES; shared fleet leases (nodes/),
fleet records (fleet/), deploy objects (deploy/) and bucket-level
listings fall outside it.
"""

import json
import sys
from collections import Counter
from urllib.parse import parse_qsl, unquote

CLASS_A = {"PUT", "POST", "LIST", "COPY"}
CLASS_B = {"GET", "HEAD"}
FREE = {"DELETE"}

# List prices in USD per million requests: (Class A, Class B). S3 is
# S3 Standard in us-east-1, where PUT/COPY/POST/LIST share the Class A
# price and GET/HEAD the Class B one; DELETE is free on both.
PRICES = {"r2": (4.50, 0.36), "s3": (5.00, 0.40)}


def cost(classes):
    """USD per provider for a class-count dict from summarize()."""
    return {provider: round((classes["class_a"] * a + classes["class_b"] * b) / 1e6, 9)
            for provider, (a, b) in PRICES.items()}

# Key prefixes whose traffic is workload cost. Everything else the nodes
# touch while running (fleet leases under nodes/, fleet records, deploy
# objects, bucket-level probes) is shared overhead, not per-write cost.
WORKLOAD_PREFIXES = ("cells/", "log/", "wake/")


def family(path):
    if path.strip("/") == "":
        return "bucket/"
    parts = path.strip("/").split("/")
    if len(parts) < 2:
        return "/".join(parts) + ("/" if path.endswith("/") else "")
    top, rest = parts[0], parts[1:]
    if top != "cells":
        if top == "log" and len(rest) >= 2 and rest[1] == "bundle":
            return "log/*/bundle"
        if top == "nodes":
            return "nodes/"
        if top == "fleet":
            return "fleet/" + rest[0] if rest else "fleet/"
        return top + "/"
    # cells/<cell>/<...>: skip the cell id.
    rest = rest[1:]
    if not rest:
        return "cells/"
    if rest[0] == "ltx":
        return "cells/*/ltx"
    if rest[0] == "own.json":
        return "cells/*/own.json"
    return "cells/*/" + rest[0]


def is_workload(key):
    """True when a classified key (or LIST prefix) is workload cost."""
    return key.startswith(WORKLOAD_PREFIXES)


def classify(record):
    """Return (billed method, key, family) for one proxy log record."""
    method = record["method"]
    key = record.get("path", "").lstrip("/")
    # Strip the bucket prefix: proxy logs path-style /<bucket>/<key>.
    # The path stays percent-encoded on the wire, so decode it here;
    # a "+" in a path is a literal plus, hence unquote, not unquote_plus.
    _, _, key = key.partition("/")
    key = unquote(key)
    if method == "GET":
        # Exact parameter match: values that merely contain
        # "list-type=2" (list-type=20, another parameter's value) stay
        # GET. parse_qsl decodes the prefix exactly once, turning both
        # %20 and "+" into a space and %2B into a plus.
        params = dict(parse_qsl(record.get("query", ""),
                                keep_blank_values=True))
        if params.get("list-type") == "2":
            method = "LIST"
            # A listing addresses a prefix, not a key: the SDK issues
            # GET /<bucket>/?list-type=2&prefix=<prefix>. Classify by
            # the listed prefix so per-cell guard LISTs land in
            # cells/*/ltx instead of bucket/.
            key = params.get("prefix", "")
    return method, key, family("/" + key)


def iter_records(path, start=0, end=None):
    """Yield parsed JSON records for the byte window [start, end).

    Streams the file (never copies the whole log) so windows over a live
    proxy log stay cheap. Offsets are byte offsets as returned by
    st_size/tell: a start that lands mid-line drops that fragment, and a
    finite end that lands mid-record drops that record, so windows at
    recorded line boundaries count exactly.
    """
    with open(path, "rb") as handle:
        if start:
            handle.seek(start - 1)
            if handle.read(1) not in (b"\n", b""):
                # Mid-line start: skip to the next whole record.
                handle.readline()
        while end is None or handle.tell() < end:
            raw = handle.readline()
            if not raw:
                break
            if end is not None and handle.tell() > end:
                # The end boundary cuts this record: it belongs to the
                # next window, not this one.
                break
            line = raw.decode("utf-8").strip()
            if not line:
                continue
            yield json.loads(line)


def empty_classes():
    return {"class_a": 0, "class_b": 0, "free": 0, "auth_failed": 0}


def summarize(path, start=0, end=None):
    """Count the log window [start, end) by billing class and scope."""
    total = 0
    billed_all = empty_classes()
    billed_workload = empty_classes()
    families = Counter()
    statuses = Counter()
    for record in iter_records(path, start, end):
        total += 1
        method, key, fam = classify(record)
        status = record.get("status", 0)
        families[f"{method} {fam}"] += 1
        statuses[str(status)] += 1
        scoped = is_workload(key)
        # R2 does not charge authentication failures; every other
        # failure (including conditional-write failures like 412)
        # stays billable.
        if status in (401, 403):
            billed_all["auth_failed"] += 1
            if scoped:
                billed_workload["auth_failed"] += 1
        elif method in CLASS_A:
            billed_all["class_a"] += 1
            if scoped:
                billed_workload["class_a"] += 1
        elif method in CLASS_B:
            billed_all["class_b"] += 1
            if scoped:
                billed_workload["class_b"] += 1
        elif method in FREE:
            billed_all["free"] += 1
            if scoped:
                billed_workload["free"] += 1
    return {
        "total": total,
        "all": billed_all,
        "workload": billed_workload,
        "families": dict(sorted(families.items())),
        "statuses": dict(statuses),
    }


def main():
    summary = summarize(sys.argv[1])
    for famline, count in sorted(summary["families"].items()):
        print(f"{famline} {count}")
    print(f"TOTAL {summary['total']}")
    billed = summary["all"]
    print(f"CLASS_A {billed['class_a']} (PUT/POST/LIST/COPY)")
    print(f"CLASS_B {billed['class_b']} (GET/HEAD)")
    print(f"FREE {billed['free']} (DELETE)")
    print(f"AUTH_FAILED {billed['auth_failed']} (401/403, not billed)")
    for provider, usd in cost(billed).items():
        print(f"USD_{provider.upper()} {usd:.6f}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("usage: count.py <logfile>", file=sys.stderr)
        sys.exit(2)
    main()
