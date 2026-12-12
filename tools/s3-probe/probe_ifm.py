"""Racing If-Match writers: is there ever more than one winner, and does the
store ever answer 409? Evidence for docs/design.md §3.1 Q3.

Two variants, both with W writers racing on one ETag per round:
- distinct: every writer's body differs from the original, so one winner per
  round is the only correct outcome.
- with-original: writer 0 rewrites the original bytes. With content-derived
  ETags (MD5) the ETag doesn't change, so a second writer may legitimately
  win too. This is what produced 46 winners in 40 rounds in the first probe.
"""
import collections
import concurrent.futures as cf
import os
import sys

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

ENDPOINT = os.environ.get("S3_PROBE_ENDPOINT", "http://127.0.0.1:9000")
BUCKET = os.environ.get("S3_PROBE_BUCKET", "cirrus-probe")
s3 = boto3.client(
    "s3",
    endpoint_url=ENDPOINT,
    region_name=os.environ.get("S3_PROBE_REGION", "us-east-1"),
    aws_access_key_id=os.environ.get("S3_PROBE_ACCESS_KEY", "minioadmin"),
    aws_secret_access_key=os.environ.get("S3_PROBE_SECRET_KEY", "minioadmin"),
    config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 1},
                  max_pool_connections=64),
)


def status(fn):
    try:
        return fn()["ResponseMetadata"]["HTTPStatusCode"]
    except ClientError as e:
        return e.response["ResponseMetadata"]["HTTPStatusCode"]


def race(variant, rounds, writers=16):
    original = b"initial"
    body = (lambda i: original if i == 0 else f"w{i}".encode()) if variant == "with-original" \
        else (lambda i: f"w{i}".encode())
    codes, winners = collections.Counter(), collections.Counter()
    with cf.ThreadPoolExecutor(32) as ex:
        for rnd in range(rounds):
            key = f"ifm-{variant}-{rnd}"
            s3.put_object(Bucket=BUCKET, Key=key, Body=original)
            etag = s3.head_object(Bucket=BUCKET, Key=key)["ETag"]
            res = list(ex.map(lambda i: status(lambda: s3.put_object(
                Bucket=BUCKET, Key=key, Body=body(i), IfMatch=etag)), range(writers)))
            codes.update(res)
            winners[res.count(200)] += 1
    print(f"{variant:13} {rounds} rounds x {writers}: status codes {dict(codes)},"
          f" winners per round {dict(winners)}")


if __name__ == "__main__":
    rounds = int(sys.argv[1]) if len(sys.argv) > 1 else 100
    try:
        s3.create_bucket(Bucket=BUCKET)
    except ClientError:
        pass
    print("endpoint", ENDPOINT, "bucket", BUCKET)
    race("distinct", rounds)
    race("with-original", rounds)
