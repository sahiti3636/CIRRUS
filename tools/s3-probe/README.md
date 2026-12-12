# s3-probe

These scripts send raw requests to an S3-compatible store and record what it returns. They bypass the Cirrus adapter. Every claim about MinIO's behavior in [docs/design.md §3.1](../../docs/design.md) and §5.2 comes from these two scripts, run against the pinned MinIO that [scripts/s3-test-server.sh](../../scripts/s3-test-server.sh) starts.

| Script | Answers |
|---|---|
| `probe.py` | Q1 conditional PUT; Q2 `If-Match` on a missing key; Q3 racing creates; Q4 range edge cases; ETag on identical content; Q5 when `LastModified` is stamped |
| `probe_ifm.py [rounds]` | Q3 racing `If-Match` writers: more than one winner? any 409? Runs a `distinct` variant and a `with-original` variant (default 100 rounds each) |

## Run

From the repo root, with Python 3 (results in design.md were taken with 3.14.7):

```sh
# 1. Pinned server (RELEASE.2025-10-15T17-29-55Z), throwaway data. Leave it running.
scripts/s3-test-server.sh

# 2. In another shell: an isolated venv, outside the repo, with the pinned dependencies.
VENV="${TMPDIR:-/tmp}/cirrus-s3-probe-venv"
python3 -m venv "$VENV"
"$VENV/bin/pip" install -r tools/s3-probe/requirements.txt

# 3. Probe. `-I` keeps the interpreter from importing anything from the cwd.
"$VENV/bin/python" -I tools/s3-probe/probe.py
"$VENV/bin/python" -I tools/s3-probe/probe_ifm.py 100
```

Configuration comes from environment variables, all optional: `S3_PROBE_ENDPOINT` (default `http://127.0.0.1:9000`), `S3_PROBE_BUCKET` (`cirrus-probe`), `S3_PROBE_ACCESS_KEY` / `S3_PROBE_SECRET_KEY` (`minioadmin`), and `S3_PROBE_REGION` (`us-east-1`). The bucket is created if it is missing.

**Don't point them at a bucket you care about.** They overwrite and delete keys named `q1`, `q2-missing`, `q3-create-*`, `q4-*`, `q5`, `etag` and `ifm-*`.

## Reading the output

- **Status codes** are the store's raw HTTP codes, not the Cirrus contract outcome. The adapter's translation table is in design.md §3.1.
- **Racing writers.** `winners per round {1: N}` means every round had exactly one 200.
  - In `with-original`, writer 0 rewrites the original bytes. The ETag is the MD5 of the content, so it doesn't change, and a second writer can legitimately also match. Rounds with 2 winners are expected there.
  - In `distinct`, more than one winner per round would be a broken CAS.
- **Q5** uploads 4 MiB, trickled over about 3 s and then about 6 s, and compares `LastModified` with the client's start and end times.
  - The client and the store must share a clock (the same host), or the offsets include their skew.
  - `LastModified − start ≈ upload duration` and `LastModified − end ∈ (−1 s, 0]` mean the store stamps at completion. Stamping at request start would give `LastModified − start ∈ (−1 s, 0]`.
  - The sub-second part varies from run to run because `LastModified` is truncated to whole seconds.

## Against AWS S3

The same scripts work against AWS S3: set `S3_PROBE_ENDPOINT=https://s3.<region>.amazonaws.com`, a real bucket, and credentials. Q5 then needs the client clock to be NTP-synced, and the result is only as accurate as that sync. As of 2026-11-13 they have **not** been run against AWS. design.md §3.1 marks every AWS claim as documented or reported, not observed.
