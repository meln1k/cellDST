#!/usr/bin/env python3
"""List stored cells/ objects and bytes per key family.

Ported from ryuzcorp/cello tools/s3bench (Apache-2.0).

Usage: stored.py <bucket>

Reads S3_ENDPOINT (the real store, not the proxy), AWS_* credentials and
AWS_REGION from the environment.

Programmatic use: inventory(s3, bucket, prefix="cells/") pages through
list_objects_v2 (never copies the whole listing) and returns total
objects/bytes plus a per-family breakdown.
"""

import os
import sys
from collections import Counter

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from count import family  # noqa: E402


def inventory(s3, bucket, prefix="cells/"):
    """Inventory one key prefix: totals plus per-family objects/bytes."""
    objects = Counter()
    size = Counter()
    kwargs = {"Bucket": bucket}
    if prefix:
        kwargs["Prefix"] = prefix
    token = None
    while True:
        if token:
            kwargs["ContinuationToken"] = token
        page = s3.list_objects_v2(**kwargs)
        for entry in page.get("Contents", []):
            fam = family("/" + entry["Key"])
            objects[fam] += 1
            size[fam] += entry["Size"]
        if page.get("IsTruncated"):
            token = page["NextContinuationToken"]
        else:
            break
    families = {
        fam: {"objects": objects[fam], "bytes": size[fam]}
        for fam in sorted(objects)
    }
    return {
        "objects": sum(objects.values()),
        "bytes": sum(size.values()),
        "families": families,
    }


def main():
    import boto3  # noqa: PLC0415  (lazy so tests import inventory without it)

    bucket = sys.argv[1]
    endpoint = os.environ.get("S3_ENDPOINT_REAL") or os.environ.get("S3_ENDPOINT")
    if not endpoint:
        print("stored.py: set S3_ENDPOINT_REAL (or S3_ENDPOINT)", file=sys.stderr)
        sys.exit(2)
    session_kwargs = {}
    if os.environ.get("AWS_ACCESS_KEY_ID"):
        session_kwargs["aws_access_key_id"] = os.environ["AWS_ACCESS_KEY_ID"]
    if os.environ.get("AWS_SECRET_ACCESS_KEY"):
        session_kwargs["aws_secret_access_key"] = os.environ["AWS_SECRET_ACCESS_KEY"]
    session = boto3.session.Session(**session_kwargs)
    s3 = session.client(
        "s3",
        endpoint_url=endpoint,
        region_name=os.environ.get("AWS_REGION", "us-east-1"),
    )
    result = inventory(s3, bucket, "cells/")
    for fam, counts in result["families"].items():
        print(f"{fam} objects={counts['objects']} bytes={counts['bytes']}")
    print(f"TOTAL objects={result['objects']} bytes={result['bytes']}")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        print("usage: stored.py <bucket>", file=sys.stderr)
        sys.exit(2)
    main()
