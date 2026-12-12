"""Raw S3/MinIO behavior probe: the evidence for docs/design.md §3.1 (Q1-Q5)
and §5.2 (when LastModified is stamped).

It talks to the store directly (boto3 + raw HTTP), bypassing the Cirrus
adapter, so it records what the *store* returns, not what the adapter turns it
into. See README.md for how to run it and docs/design.md §3.1 for the results
it produced against the pinned MinIO.
"""
import collections
import concurrent.futures as cf
import email.utils
import http.client
import os
import time
import urllib.parse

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


def get_range(key, rng):
    try:
        o = s3.get_object(Bucket=BUCKET, Key=key, Range=rng)
        return (o["ResponseMetadata"]["HTTPStatusCode"], o.get("ContentRange"),
                o["Body"].read()[:12])
    except ClientError as e:
        return (e.response["ResponseMetadata"]["HTTPStatusCode"], e.response["Error"]["Code"])


def q1_conditional_put():
    print("Q1 conditional PUT")
    s3.delete_object(Bucket=BUCKET, Key="q1")
    put = lambda body, **kw: status(lambda: s3.put_object(Bucket=BUCKET, Key="q1", Body=body, **kw))
    print("  If-None-Match:* absent  ->", put(b"a", IfNoneMatch="*"))
    print("  If-None-Match:* exists  ->", put(b"a", IfNoneMatch="*"))
    etag = s3.head_object(Bucket=BUCKET, Key="q1")["ETag"]
    print("  If-Match current        ->", put(b"b", IfMatch=etag))
    print("  If-Match stale          ->", put(b"c", IfMatch=etag))
    print("  body after the 412      ->", s3.get_object(Bucket=BUCKET, Key="q1")["Body"].read())


def q2_if_match_missing():
    print("Q2 If-Match on a missing key")
    s3.delete_object(Bucket=BUCKET, Key="q2-missing")
    print("  ->", status(lambda: s3.put_object(Bucket=BUCKET, Key="q2-missing", Body=b"x",
                                                IfMatch='"deadbeefdeadbeefdeadbeefdeadbeef"')))


def q3_racing_creates(rounds=40, writers=16):
    print(f"Q3 racing If-None-Match:* creates ({rounds} rounds x {writers} writers);"
          " racing If-Match is in probe_ifm.py")
    codes, winners = collections.Counter(), collections.Counter()
    with cf.ThreadPoolExecutor(32) as ex:
        for rnd in range(rounds):
            key = f"q3-create-{rnd}"
            s3.delete_object(Bucket=BUCKET, Key=key)
            res = list(ex.map(lambda i: status(lambda: s3.put_object(
                Bucket=BUCKET, Key=key, Body=f"w{i}".encode(), IfNoneMatch="*")), range(writers)))
            codes.update(res)
            winners[res.count(200)] += 1
    print("  status codes:", dict(codes), " winners per round:", dict(winners))


def q4_ranges():
    print("Q4 range edge cases (raw responses)")
    s3.put_object(Bucket=BUCKET, Key="q4-empty", Body=b"")
    s3.put_object(Bucket=BUCKET, Key="q4-ten", Body=b"0123456789")
    for key, rng in [("q4-empty", "bytes=-8"), ("q4-empty", "bytes=0-0"),
                     ("q4-ten", "bytes=-20"), ("q4-ten", "bytes=10-9"),
                     ("q4-ten", "bytes=3-2"), ("q4-ten", "bytes=10-15"),
                     ("q4-ten", "bytes=8-12")]:
        print(f"  {key:9} {rng:12} ->", get_range(key, rng))


def etag_identical_content():
    print("ETag on rewriting identical content")
    s3.put_object(Bucket=BUCKET, Key="etag", Body=b"same")
    e1 = s3.head_object(Bucket=BUCKET, Key="etag")["ETag"]
    s3.put_object(Bucket=BUCKET, Key="etag", Body=b"same")
    e2 = s3.head_object(Bucket=BUCKET, Key="etag")["ETag"]
    print(f"  {e1} -> {e2}: {'unchanged' if e1 == e2 else 'changed'}")


def q5_last_modified(durations=(3.0, 6.0), total=4 << 20, chunks=30):
    """Single PUT whose body is trickled out over `d` seconds. A presigned URL
    (UNSIGNED-PAYLOAD) lets the body stream; a SigV4-signed body would have to
    be read whole to hash it first. Client and store must share a clock (same
    host), or the offsets below include their skew."""
    print("Q5 LastModified: request start vs completion (single PUT, slow body)")
    url = s3.generate_presigned_url("put_object", Params={"Bucket": BUCKET, "Key": "q5"},
                                    ExpiresIn=600)
    u = urllib.parse.urlsplit(url)
    piece = b"x" * (total // chunks)
    for d in durations:
        conn = http.client.HTTPConnection(u.hostname, u.port)
        conn.putrequest("PUT", u.path + "?" + u.query)
        conn.putheader("Content-Length", str(len(piece) * chunks))
        conn.endheaders()
        t_start = time.time()
        for _ in range(chunks):
            conn.send(piece)
            time.sleep(d / chunks)
        resp = conn.getresponse()
        resp.read()
        t_end = time.time()
        lm = s3.head_object(Bucket=BUCKET, Key="q5")["LastModified"].timestamp()
        date = email.utils.parsedate_to_datetime(resp.getheader("Date")).timestamp()
        print(f"  upload {t_end - t_start:.2f}s, status {resp.status}: "
              f"LastModified - start = {lm - t_start:+.2f}s, "
              f"LastModified - end = {lm - t_end:+.2f}s, "
              f"response Date - end = {date - t_end:+.2f}s")


if __name__ == "__main__":
    try:
        s3.create_bucket(Bucket=BUCKET)
    except ClientError:
        pass  # already exists
    print("endpoint", ENDPOINT, "bucket", BUCKET)
    q1_conditional_put()
    q2_if_match_missing()
    q3_racing_creates()
    q4_ranges()
    etag_identical_content()
    q5_last_modified()
