# Cirrus design

This document explains *why* each protocol is safe. CLAUDE.md §4 states the protocols; this file must stay in sync with the code (CLAUDE.md §7.1). Each section is marked **implemented** or **planned**.

Status: M3c. Fencing, manifest CAS, recovery, the block cache, compaction and read replicas are implemented. GC (M3d) is still **planned**. Each section's heading says which.

---

## 1. Layering

```
cirrus-runtime   Clock, Sleep, Rng, Spawner, ReadAt  (traits; no real I/O)
cirrus-format    byte formats; reads only through ReadAt
cirrus-storage   ObjectStore + S3/LocalFs/Sim; implements ReadAt       (M2)
cirrus-core      memtable, iterator stack
cirrus-cache     memory + disk block cache                              (M3)
cirrus-engine    Db, writer, replicas, compactor, GC, recovery          (M2–M3)
cirrus-sim       deterministic executor, faults, model, checkers        (M4)
```

All nondeterminism (time, randomness, task spawning, I/O) enters through `cirrus-runtime` traits, so the simulator can substitute deterministic implementations. A root `clippy.toml` bans the escape hatches in every crate. The exemptions are listed in CLAUDE.md §5.

## 2. Read path building blocks (implemented)

- **Internal keys** order by user key ascending, then seq descending. A read at snapshot `s` seeks to `(k, s, kind=0)` and lands on the newest version with `seq ≤ s`. A proptest checks that the byte encoding and the struct `Ord` agree.
- **Memtable** keeps every version. Visibility is decided by the reader using the snapshot seq, so an iterator stays correct while writes continue: a write that arrives after a snapshot always has a higher seq and is filtered out. The iterator re-seeks under a short read lock on each step instead of holding the lock, so it is safe to hold across `.await`.
- **MergingIterator** merges sources given newest first. If the same internal key appears in two sources, it is yielded once. Recovery needs this. A memtable freeze can fall in the middle of one WAL object's writes, so `replay_after_wal_id` must stay *below* that object, and replaying it re-inserts writes that are already in the flushed L0 SST. Sequence numbers make the duplicates identical, so deduplicating by internal key is safe.
- **VisibleIter** turns the merged stream into a user view at a snapshot. For each user key it yields the newest version with `seq ≤ snapshot`; a tombstone hides all older versions. A proptest checks it against a `BTreeMap` model across mixed memtable and SST sources with injected duplicates.
- **Corruption** in SSTs is always detected (docs/format.md §SST), and decoders never panic on arbitrary input (proptests). The disk-cache rule (CLAUDE.md §4.10: verify, drop, re-fetch) builds on this in M3.

## 3. Object store contract (implemented, M2a: trait + `SimObjectStore`)

Every protocol below depends on exactly these semantics, so `SimObjectStore` implements them exactly and the S3 adapter (M2b) must map S3 onto them. Each operation is atomic at a single linearization point. The store is strongly consistent (read-after-write and list-after-write), as S3 has been since 2020.

| Operation | Outcome |
|---|---|
| `put(k, d, Create)` (`If-None-Match: *`) | `k` absent → write, `Ok(etag)`. `k` present → `PreconditionFailed`, nothing changes. |
| `put(k, d, IfMatch(e))` | current etag = `e` → write. Different → `PreconditionFailed`. `k` absent → `NotFound` (S3 returns 404 here, not 412). |
| `put(k, d, Overwrite)` | always writes. |
| `delete(k)` | idempotent: `Ok` whether or not `k` existed (S3 returns 204 either way). |
| `get_range(k, off, len)` | exactly `len` bytes, or `OutOfRange`. `len = 0` with `off ≤ size` → empty. |
| `get_suffix(k, n)` | last `min(n, size)` bytes + size. Empty object → empty bytes, size 0. |
| `list(prefix, start_after)` | every key with the prefix and `> start_after`, in bytewise order. The adapter does the pagination. |

**ETag**: content-derived, so identical bytes give an identical ETag, as with S3's MD5 ETag for single-part PUTs. `IfMatch` therefore can't tell "unchanged" from "rewritten with identical bytes" (ABA). Protocols must not use etags to detect intervening writes of identical content.

**LastModified**: taken from the **store's clock** (CLAUDE.md §4.9), truncated to whole seconds like S3's. It is set on every successful write; a failed conditional write leaves it unchanged.

**Errors and what they say about the outcome**:

| Error | Applied? | Retry? |
|---|---|---|
| `PreconditionFailed`, `NotFound` | no (condition was false) | no |
| `Conflict` (S3 409 `ConditionalRequestConflict`) | no | yes |
| `Unavailable` (S3 503 `SlowDown`) | no | yes |
| `Ambiguous` (timeout, connection reset, other 5xx) | **unknown** | yes, idempotently |

`Ambiguous` is the case §4 is about. A `Create` that returns `Ambiguous` and then gets `PreconditionFailed` on retry may have been **our own** write, or a competitor's. Only reading the object back and comparing a write token embedded in it can tell them apart; the tests show both. The sim injects `Ambiguous` both ways, *before* applying (request lost) and *after* applying (response lost), with identical errors, so client code can't tell which happened, exactly as with a real store.

Not modelled yet (M4): latency, which needs the virtual clock. The linearization point is where M4 will put request/response delays, letting concurrent requests interleave around it. Also not modelled: slow LISTs, and the explicit "weak store" mode.

### 3.1 Adapters (M2d)

Every store runs the same executable contract, `cirrus_storage::contract` (18 cases, one `#[test]` each via `object_store_contract_tests!`). The macro has no skip path: a store that needs external setup is `#[ignore]`d, so it shows as skipped, never as passed.

| Store | Where it runs | Status |
|---|---|---|
| `SimObjectStore` | always | passes |
| `LocalFs` | always (temp dir) | passes |
| `S3Store` against MinIO | `#[ignore]`d: `--run-ignored only` with `CIRRUS_TEST_S3_ENDPOINT` set (CLAUDE.md §8). Shown as skipped otherwise; fails if run without the endpoint | passes against the pinned MinIO (below), macOS arm64, 2026-11-13 |
| `S3Store` against AWS S3 | same | **not run**: no AWS account configured |

**Pinned test server: MinIO `RELEASE.2025-10-15T17-29-55Z`, commit `9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a`.** Start it with [`scripts/s3-test-server.sh`](../scripts/s3-test-server.sh), which uses a throwaway data directory. Every MinIO observation below is from this exact build.

MinIO's upstream repository is archived. Its binary downloads return 410, the `minio/minio` images on Docker Hub and quay.io are no longer publicly pullable (checked 2026-11-13), and the Homebrew formula is disabled on 2027-02-17. So the script builds from source at the pinned commit and refuses a tag that has moved. It has two build paths:
- a local Go toolchain (`GOTOOLCHAIN=go1.24.8`, the tag's own toolchain line);
- Docker ([`scripts/minio-pinned.Dockerfile`](../scripts/minio-pinned.Dockerfile)), with `golang:1.24.8-bookworm` and `debian:bookworm-slim` pinned by digest.

It also accepts an existing binary, such as Homebrew's, after checking that `--version` reports the pinned commit. The observations below were taken with the Homebrew binary, which reports that commit.

**LocalFs atomicity.** Every write is a temp file, fsynced, then installed atomically.
- `Create`: `link(temp, dest)`, which fails atomically with `EEXIST`. Never "check, then rename".
- `IfMatch`, `Overwrite` and `delete` hold an exclusive per-key `flock` across their read, compare and replace. All three must lock: an unlocked overwrite or delete between an `IfMatch`'s etag check and its rename would let the CAS succeed against a changed object. A crashed process releases its `flock`, so stale locks can't happen.
- Keys are percent-encoded into one flat directory, so `a` and `a/b` coexist.
- Tests on real threads cover racing creates, lost updates on an `IfMatch` counter, and `Overwrite` vs `IfMatch`. Each non-atomic variant (check-then-rename, `IfMatch` without the lock, `Overwrite` without the lock) was mutation-checked and is caught.

**S3 translations** (raw S3 behavior → contract). The AWS rows come from AWS documentation and reported behavior, not from a run here. The MinIO column is observed.

| S3 behavior | Contract |
|---|---|
| `Range: bytes=-N` on a 0-byte object → **416** | empty tail, size 0 (after HEAD confirms size 0) |
| range past the end → short body, or 416 | `OutOfRange { size }` |
| zero-length range (not expressible in HTTP) | answered from HEAD |
| `If-Match` on a missing key → 404 | `NotFound` |
| stale `If-Match` / existing key with `If-None-Match: *` → 412 | `PreconditionFailed` |
| concurrent conditional write → 409 `ConditionalRequestConflict` | `Conflict` (not applied, retry). MinIO never sends it (Q3), so a canned-response HTTP client covers this row: `http_409_on_conditional_put_is_conflict_not_applied` (mutation-checked against → `Ambiguous` / `Unavailable`). The M4 simulator must inject it too (CLAUDE.md §6.3). |
| 503 `SlowDown` | `Unavailable` (not applied) |
| no response, or 500/502/504, on a **write** | `Ambiguous` (may be applied) |
| `LastModified` in LIST with milliseconds | truncated to whole seconds |

**Observed MinIO behavior** (the pinned build above, 2026-11-13). The contract suite was run through the adapter. Raw responses come from [`tools/s3-probe/`](../tools/s3-probe/) (`probe.py`, `probe_ifm.py`; see its README for exact commands and pinned Python dependencies), which bypasses the adapter. Every row below can be reproduced from the repo.

| # | Question | Observed on MinIO | vs AWS S3 |
|---|---|---|---|
| 1 | Conditional PUT honored? | Yes. `If-None-Match: *` → 200 then 412; `If-Match` current → 200, stale → 412, and the body is unchanged after a 412. | same |
| 2 | `If-Match` on a missing key | **404** | same (documented) |
| 3 | 409 on racing conditional PUTs? | **Never.** Racing creates: 40 rounds × 16 writers, exactly one 200 per round, the rest 412. Racing `If-Match` (distinct bodies, `probe_ifm.py`): 100 rounds × 16, exactly one winner per round, 1500 × 412. In the `with-original` variant one writer rewrites the original bytes, so the MD5 ETag is unchanged and a second writer can match. That gives 2 winners in 13 of 100 rounds, which is correct CAS behavior for content-derived ETags. | **differs**: S3 documents 409 `ConditionalRequestConflict`. The adapter maps 409 → `Conflict` regardless; with MinIO that path is not exercised. |
| 4 | Suffix range on an empty object | **206** with an empty body and a malformed `Content-Range: bytes 0--1/0` | **differs**: S3 returns 416. The adapter handles both (it only uses the total after `/`, and on 416 it HEADs). |
| 5 | When is `LastModified` stamped? | At **completion**: see §5.2 | not verified on S3 |

Other observations:
- **Invalid range** `bytes=10-9` → **416 `InvalidRange`**. RFC 9110 would also allow ignoring it and returning the whole object (200). This exposed adapter bug B-7: a zero-length range at a non-zero offset was sent as such a range.
- **Range starting at or past the end** (`bytes=10-15` on 10 B) → 416. A range that is only partly past the end (`bytes=8-12`) → 206 with the short body `89`. The adapter maps both to `OutOfRange`.
- **ETag = MD5 of the content** (single PUT). Rewriting identical content keeps the ETag, so a later `If-Match` with the old ETag still succeeds. The contract allows this (content-derived ETags, §3). The engine never relies on an ETag changing when content does not.
- **Multipart uploads** were not probed. The adapter uses single PUTs only.

## 4. Writer fencing (implemented, M2b: `cirrus_engine::wal`)

See CLAUDE.md §4.4. Code: `crates/engine/src/wal.rs`. Scripted interleavings: `crates/engine/tests/wal_fencing.rs`.

### 4.1 Mechanism and invariants

- **I1, dense and create-only.** Every WAL PUT is `If-None-Match: *` at the id after the last one this writer confirmed. So each id is written at most once, by exactly one writer.
- **I2, never skip.** Once records are sealed into an object for id `i`, the writer resends *exactly those bytes*, with the same token, at `i` until it is confirmed or the writer is fenced. Transient failures leave the object in flight, and new appends go into the next batch. The writer never writes `i+1` while `i` is unresolved, and once fenced it issues no further PUTs.
- **I3, resolve before judging.** `PreconditionFailed` on our PUT means "ours or theirs". We read the 56-byte header back (`get_range(key, 0, 56)`):
  - token matches → it was our own earlier, ambiguous attempt → success;
  - anything else → fenced, permanently;
  - the object vanished before the read-back → fenced too: we can't prove it was ours, and stopping is always safe.
- **I4, ack only durable.** A ticket resolves `Ok` only after the object holding its records is confirmed. On fencing, every unconfirmed ticket resolves `Err(Fenced)`.
- **Opening.** The new writer claims `max(listed max, replay_after_wal_id) + 1` with an empty fencing object. If that id is taken (412, foreign token), it re-lists and retries. The `replay_after_wal_id` floor matters because GC may delete WAL ids `≤ replay_after_wal_id`. If it deleted all of them, a writer that only listed would reuse ids that replay skips.

### 4.2 Why it is safe (corrected)

Claim: every write acknowledged by an earlier writer `W` is in an object with id `< F`, where `F` is the fence id of the writer `W'` that superseded it. So `W'` replays it.

- `W` has at most one object in flight, and writes ids in order. Say `W`'s last confirmed id is `c`, so its in-flight target is `t = c + 1`.
- `W'` listed max `n ≥ c` and claimed `F = n + 1` (or a later id after re-listing). There are two cases:
  - `W`'s in-flight object at `t` landed before `W'` listed. Then `n ≥ t`, so `F > t`. `W` may confirm `t` later, even *after* `F` exists, via I3: a 412 with its own token. That acknowledgement is safe because `t < F` and the object existed when `W'` listed, so `W'` replays it. (Test: `ambiguous_put_applied_then_fenced_then_retry_acks_safely`.)
  - It hadn't landed. Then `F = t`, or `F > t` if something else landed at `t` first. Either way `W`'s next PUT targets an id `≥ t` that `W` doesn't own, gets 412 with a foreign token, and `W` stops.
- In both cases the first id `W` would write at or above `F` is **exactly `F`**, because by I2 it never skips. `F` holds `W'`'s fencing object, so `W` is fenced there.

(The earlier version of this section claimed "every acked write predates the fence". That is false: an acknowledgement can come after the fence, as the first case shows. The safety comes from the id order, not the time order.)

**Rule this depends on: GC never deletes *any* fencing object.** The argument needs the object at `F` to still exist whenever `W` gets there, and `W` can be paused arbitrarily long (CLAUDE.md §6.2). Take a chain: `W1` fenced by `W2` at `F2`, then `W2` fenced by `W3` at `F3`. Paused `W1` still targets `F2`. If GC kept only the *latest* fence and deleted `F2`, `W1`'s create-only PUT at `F2` would **succeed**, and `W1` would acknowledge a write that `W3` never replayed. The negative-control test `deleting_a_superseded_fence_object_would_let_a_zombie_ack` reproduces exactly this. CLAUDE.md §4.9 previously said "the fencing WAL object" (singular), and now says every one.

Cost: one 57-byte object per writer takeover, kept forever. GC can identify fencing objects from LIST metadata alone: a WAL object whose size is exactly 57 bytes (header + empty record list) is a fencing object, since group commit never writes an empty batch.

Two subtler cases are safe:

- **`W`'s own landed in-flight object at `t < F` is replayed, then deleted by GC, then `W` retries `t`.** The create succeeds, re-creating byte-identical content, and `W` acknowledges. That's safe: `W'` already replayed exactly those bytes.
- **No timing assumption.** Nothing above depends on clocks or on the grace period. A zombie paused for days is still fenced at `F`.

### 4.3 Covered by scripted tests

- the zombie race for `n+1`, both outcomes;
- two new writers racing for one fence;
- a zombie two takeovers behind;
- ambiguous PUT × {applied, not applied} × {crash before the acknowledgement, retry after fencing};
- the response lost after apply, then a crash mid-request;
- the object vanishing between the 412 and the read-back;
- transient exhaustion keeping the in-flight object;
- flush cancellation releasing the flush lock;
- identical record batches from two writers at the same epoch;
- the interval-driven group-commit loop.

Each fencing invariant was mutation-checked: 10 mutants, all caught.

### 4.4 Resolved in M2c

See §6: epoch ordering (§6.1), the acknowledgement path (§6.3), and replay (§6.1, step 3).

## 5. GC clock rule (design decision, planned M3)

CLAUDE.md §4.9 records the decision: GC age is `store_now − object.LastModified`. Here `store_now` is the `LastModified` of `gc/clock-probe`, which GC overwrites and HEADs on each run.

Why it is safe: both timestamps come from the object store's single clock, so clock skew between our processes (which the simulator injects, CLAUDE.md §6.3) cannot make an object look older than it is. A GC process whose clock runs fast cannot shorten the grace period. Process clocks are used only for timeouts and pacing.

The alternative not chosen was a commit timestamp per manifest. It still depends on the writer's clock, and it says nothing about objects that no manifest references (orphaned SSTs from a crashed flush or compaction).

### 5.1 Second-resolution `LastModified`: the +1 s margin

**Rule:** delete only if `observed_age > gc_grace_period + 1 s`, where `observed_age = LM_probe − LM_obj`.

**Why 1 s is enough.** Let `T_obj` and `T_probe` be the true store times at which the object's PUT and the probe's PUT linearized. Both stamps are truncated: `LM = ⌊T⌋` (whole seconds), so `T − 1 < LM ≤ T`. Then

```
observed_age = ⌊T_probe⌋ − ⌊T_obj⌋  <  T_probe − (T_obj − 1)  =  true_age_at_probe + 1
```

The two truncation errors partly cancel. The observed age can **over**-state the true age by strictly less than 1 s; it can never over-state it by 2 s. So `observed_age > grace + 1` implies `true_age_at_probe > grace`. GC deletes only after its probe PUT has linearized, so at deletion time the true age is at least `true_age_at_probe`, which is more than `grace`.

**When the margin matters.** Observed ages are whole seconds. With a strict `>` and a whole-second `gc_grace_period`, the rule without the margin is already safe: `observed > 600` means `observed ≥ 601`, which means true age > 600. It fails in two cases:

- **A grace period that isn't a whole number of seconds.** It is a configurable `Duration`. With grace 600.5 s, `T_obj = 0.99` and `T_probe = 601.0`, the observed age is 601 > 600.5, but the true age is 600.01 < grace.
- **A non-strict `>=`.** An observed 600 ≥ 600 can be a true age of 599.01.

The +1 s margin makes the rule safe for any `Duration` and either comparison, at a cost of at most 2 s of extra retention. `cirrus_engine::gc::old_enough` implements it, and its proptest checks the implication with ages sampled right at the boundary.

**Failure directions are safe.** If the probe PUT is lost or ambiguous and HEAD returns an *older* probe, `store_now` is under-stated. Every age then looks smaller and GC deletes less. Objects written after the probe have `LM_obj ≥ LM_probe` and are never candidates.

### 5.2 Assumptions checked against real stores (M2d)

- **Completion stamping is safe (the reason, not just the measurement).** An object isn't visible to LIST, HEAD or GET until its upload completes. The GC clock probe (`gc/clock-probe`) is an object stamped the same way. So `LM_obj` is never earlier than the moment the object could first have been referenced or read, and `store_now − LM_obj` can't overstate its age: completion stamping can't make an object look older than it is. This holds **only for single-part uploads**. If multipart uploads are ever added, re-check it: AWS is widely reported to stamp multipart objects with the *initiation* time, which would make them look older by the upload duration.
- **When `LastModified` is stamped: at completion on MinIO (verified, 2026-11-13; `tools/s3-probe/probe.py` Q5).** The argument assumes `LastModified` is (close to) the time the PUT *became visible*. If it were the request's start, a slow upload would look older than it is by its upload duration, and `gc_grace_period` would also have to exceed the longest upload. Probe: a single 4 MiB PUT whose body was trickled over about 3.1 s, then about 6.1 s.

  | Upload duration | `LastModified` − request start | `LastModified` − response received |
  |---|---|---|
  | 3.14 s | +2.16 s | −0.98 s |
  | 6.10 s | +5.01 s | −1.08 s |
  | 3.10 s (rerun from the repo scripts) | +2.79 s | −0.31 s |
  | 6.12 s (rerun from the repo scripts) | +5.69 s | −0.43 s |

  `LastModified` tracks the end of the upload, not its start. The sub-second offset before completion is whole-second truncation, and it equals the response `Date`. The client and MinIO share one host clock, so there is no skew. **Not verified on AWS S3**, which documents it only loosely ("object creation date"). For multipart uploads AWS is widely reported to stamp the *initiation* time; the adapter doesn't use multipart. If multipart is ever added, re-examine the grace period. Until AWS is checked, `gc_grace_period` (10 min) should still exceed any single PUT plus manifest commit, so the argument holds even with start-stamping.
- **Monotonicity.** The store clock must not step backwards by more than the margin between the object's write and the probe's write. The simulated store has a single, non-decreasing store clock, independent of every process clock.

## 6. Manifest CAS, recovery and replay (implemented, M2c: `cirrus_engine::{manifest, db}`)

Code: `crates/engine/src/manifest.rs` and `crates/engine/src/db.rs`. Crash-point tests: `crates/engine/tests/recovery.rs`.

**Manifest commit.** A commit writes `manifest/{v+1}` with `If-None-Match: *`. Each version carries the object header, so an ambiguous PUT is resolved by token, the same as for the WAL (§4.1, I3). On a lost race, the committer re-reads the newest version and re-applies its **edit**, a function of the base manifest (the rebase). Edits must be **idempotent**: a commit whose outcome stayed unknown is retried later as a new call with a new token. If the earlier attempt landed, the edit sees its own effect in the base and reports `AlreadyApplied` instead of applying twice.

**Rule: "already applied" must test a marker that only moves forward.** It must never test the *presence* of something a later edit can remove. The first implementation broke this rule. It checked "is my SST id in L0?", and this sequence defeats that check:

1. the flush commit lands, but its response is lost;
2. the compactor moves that SST out of L0 into a sorted run;
3. the writer retries, doesn't find its id in L0, and adds the SST again.

The result is a duplicate reference, and GC could later delete the SST while the manifest still points at it (docs/bugs.md, B-6). Markers per edit type:

| Edit | Marker | Why it only moves forward |
|---|---|---|
| writer flush | `flushed_seq ≥ memtable.max_seq` | Only writer flushes advance `flushed_seq`, oldest memtable first, one at a time. Seqs strictly increase, and a new writer's seqs start above everything it replayed (§6.1). Compaction never touches it. |
| writer epoch bump | none needed | It never reports `AlreadyApplied`: it always bumps relative to the base. A retried open after an unknown outcome bumps again; epochs needn't be dense. |
| compactor commit (M3b, §8.3) | `last_compaction_id ≥ job id` | Manifest field (format v2) that only compactor commits advance. Each sets it to its job id, and job ids are `base.last_compaction_id + 1`. It is *not* "are my output SSTs present" (a later compaction can merge them away), nor "are my inputs gone" (inputs leave for other reasons too). Test: `compactor_retry_after_writer_flush_does_nothing`. |

`replay_after_wal_id` is **not** usable as the flush marker. Two consecutive flushes can legitimately target the same value, when the second memtable's records are all still in the open WAL batch. (Test: `flush_retry_after_compaction_moved_the_sst_does_nothing`.)

### 6.1 Open: epoch bump → WAL fence → replay

1. **Epoch bump.** CAS-commit `writer_epoch + 1`, relative to whatever base the CAS finally lands on, so a rebase re-bumps. From this commit on, every manifest commit by an older writer fails. Its CAS gets 412, it rebases, its edit sees `writer_epoch ≠ mine`, and it stops with `EpochFenced`.
2. **WAL fence** at `max(listed max, replay_after_wal_id) + 1` (§4).
3. **Replay** WAL objects with ids in `(replay_after_wal_id, fence)` into the memtable. Set `next_seq = max(manifest.next_seq, max replayed seq + 1)`.

*Why this order.* If the fence came first, the old writer could still commit a flush between the fence and the bump, advancing `replay_after_wal_id` after we had read it. We would then replay from a stale point, which is merely wasteful, but our first flush commit would also have to merge their L0 change. With bump-first, no stale commit can land after step 1, so the `replay_after_wal_id` we read in step 2 is final for the previous writer. Every write the previous writer acknowledged is then either in an SST referenced by that manifest, or in a WAL object with id in `(replay_after_wal_id, fence)`, which we replay.

*A crash between the bump and the fence* is harmless. The next opener bumps again (epochs are cheap and needn't be dense), and the old writer, if still alive, keeps writing WAL objects. Those land below the next opener's fence and are replayed. The old writer just can't commit manifests any more. (Test: `crash_between_epoch_bump_and_fence`.)

### 6.2 Flush: freeze → SST PUT → manifest CAS

1. **Freeze.** Under the lock that also serializes appends, move the active memtable to the frozen queue. The new active memtable records `first_wal_id = wal_id_of(open_ticket)`: every record appended from now on lands at a WAL id ≥ that.
2. **SST PUT** under a fresh ULID-like id (48 bits of clock ms + 80 random bits). Ids are unique, so a plain PUT is idempotent under retries.
3. **Manifest CAS:**
   - add the SST at the front of L0;
   - set `replay_after_wal_id = max(base, first_wal_id(next memtable) − 1)`;
   - set `next_seq ≥ sst.max_seq + 1`;
   - set `flushed_seq = memtable.max_seq`;
   - fail with `EpochFenced` if `writer_epoch` moved;
   - report `AlreadyApplied` if `flushed_seq ≥ memtable.max_seq` already.

**Why `first_wal_id(next memtable) − 1`, and not "the id of the frozen memtable's last write".** One WAL batch can hold the frozen memtable's last records *and* the new memtable's first records. Advancing past that object would skip the new memtable's records in it on replay, which loses acknowledged writes. A lower bound captured at freeze time can't be overtaken. The cost is replaying at most one object whose earlier records are already in the SST. Those are byte-identical internal keys, deduplicated by `MergingIterator` (§2) and harmless in the memtable. (Test: `freeze_inside_a_shared_wal_batch_loses_nothing`.)

**Crash points.** No acknowledged write is lost at any of them; tests in `recovery.rs`:

| Crash after | State in the store | Recovery |
|---|---|---|
| append, before the WAL PUT | nothing | write lost; it was never acknowledged |
| WAL PUT applied, before the ack | WAL object | replayed (a "maybe" write; allowed) |
| ack | WAL object | replayed |
| SST PUT, before the manifest CAS | WAL + orphan SST | replayed from the WAL; the orphan SST is unreferenced (see below) |
| manifest CAS applied, response lost | WAL + SST + manifest | SST via manifest; WAL replayed from the new `replay_after_wal_id` |

**Orphan SSTs are expected, and GC (M3) is responsible for them.** A crash or cancellation between the SST PUT and the manifest commit leaves an SST that no manifest references. So does a flush retried in a *new* process, which can't reuse the old upload. Orphans are harmless: nothing reads them. M3's GC deletes them once they are older than `gc_grace_period + 1 s` by the store clock and unreferenced by any retained manifest (§5, CLAUDE.md §4.9). The grace period protects an SST whose flush commit is still in flight. (Planned test: `gc_deletes_orphan_sst_from_crashed_flush_after_grace`.)

### 6.3 The acknowledgement path

`Db::put` appends to the WAL batch and inserts into the active memtable **under one lock**, so WAL order equals seq order and `first_wal_id` bounds hold. It then awaits `wait_durable(ticket)`. The batch is written by the group-commit driver every `wal_flush_interval`, or inline by the write that pushes it past `wal_flush_bytes` (CLAUDE.md §4.3). Reads on the writer see not-yet-durable writes (read-your-writes). If the writer crashes, those are "maybe" writes (CLAUDE.md §6.4).

## 7. Block cache (implemented, M3a: `cirrus-cache`)

Code: `crates/cache/`. Tests: `crates/cache/tests/block_cache.rs`, plus two engine tests in `crates/engine/tests/recovery.rs`. The disk entry format is in format.md §Disk cache entry.

**Shape.** Reads go memory → disk → object store (CLAUDE.md §4.7 step 4, §4.10).
- The key is `(sst_id, block_offset)`. SSTs are immutable, so the bytes under a key never change and nothing is ever invalidated. Unreferenced SSTs simply stop being read and age out.
- `CachedReader` wraps an SST's `ReadAt`, so `SstReader::read_block` (`read_range(handle.offset, handle.len)`) is cached without the SST format knowing about it. Tail reads, once per SST open, pass straight through.
- `Db` reads every SST through a cache, given in `DbOptions::block_cache` or a private 64 MiB memory-only default. Several `Db`s can share one cache and its budget.

**Disk failures are misses, never errors.** The cache never trusts the disk.
- Every disk read is verified: crc, magic, version, key, and length.
- Each of the following drops the entry (index and file), counts it, and fetches the block from the store:
  - a bad entry (bit flip, torn write, wrong key) → `disk_corrupt`;
  - an I/O error → `disk_read_errors`;
  - an indexed file that has vanished, e.g. an unsynced write lost in a crash → `disk_lost`.
- A failed write, ENOSPC included, is unindexed and its partial file is removed (`disk_write_errors`). The block is still served, and still cached in memory.
- If the disk can't even be listed at startup, the disk tier starts empty.
- Why this is safe: the object store holds every block durably (SSTs are immutable and GC never deletes a referenced one, §5). The disk is only a copy, so any doubt about it is resolved by re-reading the original. The checksum covers the whole entry, header included, so a corrupt block can only reach a reader if crc32c misses the error. Every single-bit error is caught (proptest `any_bit_flip_is_detected`). The block also carries its own crc32c from the SST format, which `Block::decode` verifies again.

**Single-flight.** Concurrent misses on one key share one fetch.
- The first reader registers a flight and leads; later readers wait on it (`singleflight_joins`).
- The leader does the disk lookup *and* the store read, so a burst of misses costs one disk read or one GET, never N.
- "Memory hit, join a flight, or lead" is **one decision under the flights lock**. The leader fills memory *before* removing its flight (also under that lock), so a new reader sees either the flight or the block, never neither.
  - The first version checked memory lock-free, then took the flights lock, and had each new leader re-check memory. The re-check did prevent a second fetch. But it was only reachable when another thread landed in the gap between the two lock sections, so no deterministic test could exercise it, and cargo-mutants showed a mutant of it surviving (bugs.md B-8, corrected). The single locked decision removes the gap, and every branch of it is tested deterministically.
  - **No single-threaded schedule can reach that kind of gap,** the M4 simulator's included: there is no `.await` inside it, and a cooperative scheduler only switches tasks at an `.await`. The guard against reintroducing it is therefore a real-thread stress test, `b8_concurrent_misses_on_one_block_cost_one_fetch_memory_only`, which lives in `cirrus-storage`'s exempt `local_disk.rs`. It was checked by putting the gap back (it failed 3 of 3 runs).
  - Lock order is flights → memory, and no lock is held across an `.await`.
- A store error goes to every waiter and is not cached; the next read retries.
- If the leader's future is dropped mid-fetch (cancellation, or a crash in the simulator), a guard marks the flight abandoned and wakes the waiters. One of them leads a new fetch, so waiters can't hang (`a_cancelled_leader_hands_over_to_a_waiter`).

**Limits and eviction.** Each tier is a byte-bounded LRU.
- Memory charges block bytes. Disk charges entry bytes, block + 41.
- Insertion evicts least-recently-used entries until the tier fits. A block bigger than a whole tier bypasses that tier.
- The disk index is rebuilt from `DiskStore::list` at startup, sorted by name so the initial LRU order is deterministic. If the new limit is smaller, entries are evicted down to it.
- Tests check the limits after every operation, against the actual bytes on the simulated disk, not just the cache's own accounting.
- LRU rather than S3-FIFO: CLAUDE.md §4.10 allows LRU for the MVP. S3-FIFO can replace `Lru` behind the same interface once M6 measures hit rates.

**Counters (`CacheStats`).** Hits and misses per tier, disk faults by kind, store fetches and bytes, evictions per tier, and single-flight joins. They are relaxed atomics that the cache only increments and never reads in a decision, so they can't change behavior. `runs_are_deterministic` checks that one seed gives identical counters and disk contents.

**Determinism.** `cirrus-cache` is fully restricted (CLAUDE.md §5).
- The only disk access is the `DiskStore` trait.
- `SimDisk` is the deterministic implementation, and all its randomness comes from the injected `Rng`. It draws a fixed number of values per request, so the RNG stream doesn't depend on outcomes.
- It injects (§6.3):
  - torn writes (a prefix stored, `Ok` returned);
  - no-op fsync (visible, but lost or torn by `crash`);
  - ENOSPC (partial prefix, then an error), also triggered by a real capacity;
  - bit flips on read;
  - read errors.

**The trait and its implementations.** `DiskStore` lives in `cirrus-runtime`, next to `ReadAt`, so `cirrus-cache` (restricted) and `cirrus-storage` (home of the real-I/O exemptions) can both use it without depending on each other. Names are 1–255 bytes of `[A-Za-z0-9._-]`, not starting with `.`, which keeps every name a plain file. One contract suite, `cirrus_runtime::disk_store_contract_tests!` (feature `test-util`), runs against both implementations. Fault injection is `SimDisk`-only.
- `SimDisk` (`cirrus-cache`): deterministic, in memory, injects the faults above.
- `LocalDisk` (`cirrus-storage/src/local_disk.rs`, exempt module, CLAUDE.md §5): a real directory, the production backend.

**`LocalDisk`.** The directory layout:

```text
LOCK      flock, held for the life of the LocalDisk
entries/  one file per name; only complete, fsynced files appear here
tmp/      writes in progress
```

- **Atomic entries.** A write goes to `tmp/{seq:016x}.tmp` (opened `create_new`). The file is written, fsynced, and renamed over `entries/<name>`, and then `entries/` itself is fsynced. A reader sees the old file or the new one, never a mix. A crash leaves at most a file in `tmp/`. If any step fails, the temp file is removed and the cache treats the error as a failed write (unindexed, `disk_write_errors`). ENOSPC maps to `DiskError::NoSpace`.
- **One owner per directory.** `open` takes a non-blocking exclusive flock on `LOCK` and fails if another `LocalDisk`, in this process or another, holds it. Single ownership is what makes the next point safe, and it also means a temp name needs no pid.
- **Restart.** `open` deletes everything in `tmp/` (garbage from a crashed write) and fsyncs it. `BlockCache::with_disk` then rebuilds the LRU index from `list`, and evicts down to the configured limit if it is lower than before. Tests check the bytes actually on disk against that limit.
- **Why atomicity isn't what keeps readers safe.** The cache still verifies every entry (crc, magic, version, key, length) and treats anything wrong as a miss. Atomic rename only means that on a healthy disk, correct entries aren't thrown away after a crash. A disk that lies about fsync or flips bits costs a refetch, never a wrong answer.
- **Blocking I/O.** The work happens synchronously inside the returned future, like `LocalFs`. That is fine for the single-threaded executors used so far. A production runtime that shouldn't block its workers needs an offloading wrapper, or the `io_uring` stretch goal. That decision is deferred to the benchmarks (M6).
- **Tests** (`local_disk::tests`):
  - the shared contract;
  - temp cleanup on open;
  - lock exclusivity;
  - name validation, including a 255-byte name, to show temp names stay within the OS limit;
  - I/O error mapping;
  - 8 real threads writing, reading and removing three names, never seeing a partial file;
  - `BlockCache` over `LocalDisk`: restart gives disk hits, a lower limit deletes down to it, a planted half-written temp file is ignored;
  - the B-8 single-flight stress test above.

## 8. Compaction (implemented, M3b: `cirrus_engine::compactor`, binary `cirrus-compactor`)

Code: `crates/engine/src/compactor.rs`. Tests:
- unit tests in that file (policy, commit edit);
- `crates/engine/tests/compaction.rs` (interleavings, crash points, fencing, property test);
- `crates/cli/tests/compactor_bin.rs` (the binary, end to end).

The compactor is a separate process with its own `compactor_epoch` (CLAUDE.md §4.8). A **job** goes pick → merge → upload outputs → manifest CAS. The writer keeps running throughout.

### 8.1 Which SSTs a job may merge

**The read order is the contract.** `get` returns the first match it finds, in this order: memtables, then L0 newest → oldest, then sorted runs newest → oldest. So reads are correct exactly when this invariant holds:

> **(R)** For any user key, if version *a* is newer than version *b* (higher seq), then *a*'s source comes no later than *b*'s source in the read order.

Flushes keep (R) true. Memtables are flushed oldest first, and each flush is *prepended* to L0. So L0 is ordered by seq, and everything in L0 is newer than everything in the runs.

**A job's inputs must be a contiguous segment of the read order that ends at the L0/run boundary or spans it.** Concretely: **the oldest contiguous L0 SSTs** (`pick` takes all of L0 at pick time, which is that suffix) **plus a prefix of the sorted runs** (the newest ones). The output becomes the newest sorted run. That is exactly the position the segment occupied, just below the L0 SSTs flushed after the pick.

Why this is safe:
- Replacing a contiguous segment of the read order by one source in the same place leaves every relative order with the sources outside it unchanged.
- Inside the output there is at most one version per user key.
- So (R) still holds.

Any other shape breaks (R). Each of these was injected as a mutation, and the property test caught all three (§8.7):
- **Merging the newest L0 SSTs while older ones stay in L0.** The output, a run, sits below the older L0 SSTs, so an older L0 version is read before a newer version in the output.
- **Merging an older run but not a newer one.** The output, placed first among the runs, puts that older run's data above the newer run.
- **Placing the output below runs it should sit above.**

`apply` also refuses to commit unless the inputs are still exactly the L0 suffix and the run prefix (`CompactionConflict`), so a wrong plan can't be committed silently.

*Alternative not chosen:* `get` could compare seqs across every level and drop the ordering rule. The cost is that every point read would read every level, instead of stopping at the first match. That means one GET per level on cache misses, which is the cost this engine exists to avoid.

### 8.2 Size-tiered policy (`CompactionPolicy`)

The strategy is size-tiered sorted runs, not leveled. It rewrites data fewer times, and on object storage every rewrite is paid for in PUTs and GETs (CLAUDE.md §4.8).

| Parameter | Default | Meaning |
|---|---|---|
| `l0_trigger` | 4 | Start a job when L0 has at least this many SSTs (values below 1 act as 1). |
| `size_ratio` | 2 | Walking the runs newest first, a run joins the job while its size is ≤ `size_ratio` × the bytes already in the job. Similar sizes merge, so run sizes grow geometrically and there are O(log(data ÷ flush size)) runs. 0 never pulls a run in unless forced. |
| `max_sorted_runs` | 8 | After the job, at most this many runs remain; runs are forced in, newest first, until that holds (values below 1 act as 1). This also triggers a job with no L0 when there are too many runs. |
| `target_sst_bytes` | 64 MiB | Output runs are split into SSTs of about this size, at user-key boundaries, so the SSTs in a run never overlap. |

**Why these defaults:**
- A trigger of 4 bounds point-read fan-out in L0 at 4 extra bloom checks, while batching L0 SSTs into one rewrite.
- A ratio of 2 is the usual tiered choice: each byte is rewritten about log₃(total ÷ flush) times.
- 8 runs keeps worst-case read fan-out small.
- 64 MiB matches `memtable_bytes`.

All four are flags on `cirrus-compactor`. M6 will measure them against cost per million ops.

**Merging.** `MergingIterator` merges the inputs. Internal-key order yields each user key's newest version first. The job keeps that one version and drops the rest (§8.4). A tombstone is dropped only if the job includes the bottom-most run, or no runs exist (`Plan::drop_tombstones`), because only then is nothing older than the inputs left to resurrect.

### 8.3 Commit, rebase and retries

**The job id** is `last_compaction_id + 1` of the manifest the job was picked from. The output run takes the job id as its run id.

The commit is a CAS through `manifest::commit`, like every commit (§6), with the edit `compactor::apply(base, epoch, job_id, plan, output)`, which checks, in this order:
1. **Epoch:** `base.compactor_epoch ≠ mine` → `EpochFenced`, which is permanent: stop.
2. **Marker:** `base.last_compaction_id ≥ job_id` → `AlreadyApplied`, and nothing is written.
3. **Inputs:** they must still be the last L0 SSTs and the first runs, by id; otherwise `CompactionConflict`, and the job is abandoned with its outputs as orphans.
4. **Edit:** remove those L0 SSTs, replace those runs with the output run (or with nothing, if every entry was a dropped tombstone), and set `last_compaction_id = job_id`. `next_seq`, `flushed_seq` and `replay_after_wal_id` are untouched.

**Why rebasing over the writer is safe.** Each side's edit touches fields the other doesn't, and each applies to whatever base the CAS finally lands on:
- A writer flush only *prepends* to L0 and advances `replay_after_wal_id`, `next_seq` and `flushed_seq`. So after any number of flushes, our inputs are still the L0 suffix, and the flushes' SSTs survive our edit.
- The compactor's edit only changes the L0 suffix, the run prefix and `last_compaction_id`. So the writer's rebased flush keeps our run.
- A writer epoch bump copies the base, compactor fields included.

Tests:
- `writer_flush_between_compactor_read_and_commit`: the compactor loses the CAS, rebases, and keeps the new L0 SST;
- `compactor_commit_between_writer_flush_read_and_commit`: the writer loses, rebases, and keeps the run;
- `apply_replaces_the_inputs_and_keeps_newer_l0` (unit).

**Why epoch before marker.** Consider a zombie compactor holding a pending job *j* whose commit never landed. A new compactor bumps the epoch and commits its own job, also numbered *j*, because it planned from the same marker. If the marker were checked first, the zombie would see `last_compaction_id ≥ j`, report `AlreadyApplied` (success) for a job that never ran, and carry on as if it still owned compaction. With the epoch checked first, it stops with `EpochFenced`. Test: `a_stale_compactors_pending_job_is_epoch_fenced`, which covers exactly this case.

**Unknown outcomes.**
- Inside one commit call, an ambiguous PUT is resolved by the header token (§4.1 I3): `ambiguous_compaction_commit_is_resolved_by_token`.
- If the call fails with a store error or contention, the outcome is unknown. The job, with its uploaded outputs, is kept as *pending*, and the next `compact()` retries that exact commit. The marker then answers "already applied" if the earlier attempt landed: `compactor_retry_after_writer_flush_does_nothing`, where a writer flush lands in between, so presence checks on the base would be meaningless.
- If the process dies instead, the next compactor picks from the newest manifest, whose marker already reflects the landed job: `crash_after_an_ambiguous_commit_is_resolved_by_the_marker`.

**Job ids after a crash before commit.** The next compactor plans from the same marker, so it reuses the crashed job's id. That is safe: the crashed job never committed, and its process is fenced by the new epoch.

**The writer's view.** The writer keeps reading its own manifest until its next flush commit rebases, or until `Db::refresh_manifest` adopts a newer one (which fails with `EpochFenced` if a newer writer took over). Reading a stale manifest is correct: the input SSTs it references still exist. **GC (M3d) must keep a replaced input SST for the whole grace period** (CLAUDE.md §4.9), because the writer and the read replicas (§9) may still be reading it.

### 8.4 Shadowed versions and snapshots

**Assumption (revisit if snapshots or checkpoints are added):** no reader ever reads at a snapshot older than "now". `Db::get` and `Db::scan` read at `MAX_SEQ`, and there is no snapshot API. So a job keeps only the newest version of each user key, plus that version's tombstone when it can't be dropped (§8.2). Versions it hides are unreachable and are dropped.

Snapshots, or the checkpoint stretch goal, would need jobs to keep, for each live snapshot, the newest version at or below it. The manifest's reserved tag 8 is where checkpoints would record the seqs to keep.

### 8.5 Crash points

| Crash after | State in the store | Next compactor |
|---|---|---|
| reading the manifest / merging | nothing new | picks again |
| uploading some or all outputs, before the commit | orphan SSTs, referenced by no manifest | bumps the epoch, picks the same inputs, writes new outputs; the orphans are GC's (M3d). Test: `crash_after_outputs_before_commit_leaves_orphans_and_the_next_job_works` |
| the commit applied, response lost | committed manifest | sees the marker; picks only new work |
| the commit, before the writer noticed | committed manifest | (nothing to do; the writer rebases or refreshes) |

No crash point can lose data. A job never deletes anything: inputs stay in the store until GC, and a manifest either references the inputs or the complete output run, never a partial one.

### 8.6 The process

`cirrus-compactor --store local:PATH | s3:BUCKET [--root P] [--once] [--interval-ms N] [policy flags]`:
- `s3:` requires building `cirrus-cli` with `--features s3`, which keeps the AWS SDK out of default builds.
- On start it opens (`compactor_epoch + 1`) and then loops on `compact()`. After `Nothing` it sleeps; on a transient error it logs and retries the pending job next round.
- `EpochFenced` exits 1: a newer compactor owns the database. Bad usage exits 64.
- The binary only supplies the real store, wall clock, tokio timers and an OS-seeded `Rng`. Everything else is the deterministic engine code.

### 8.7 Tests

- **Property test.** `reads_match_the_model_under_any_interleaving` (proptest default 256 cases, or `PROPTEST_CASES`; policy randomized per case) runs random puts, deletes, flushes, compactions, manifest refreshes and writer/compactor restarts.
  - After every step, every `get` plus a full scan and a range scan must match a `BTreeMap` of acknowledged writes.
  - After every compaction, a freshly opened writer reading the compacted manifest must match too.
  - At the end, structure is checked: runs don't overlap, and every referenced SST opens.
- **How the property test was checked.** Three wrong SST choices were injected, each with `apply`'s input check relaxed to a presence check, so only the model could notice: output below older runs; newest L0 instead of oldest; skipping the newest run. The test failed for each, at 1000 cases and in 3 of 3 runs at the default 128. The control (relaxed check, correct choice) passed. The shrunk counterexamples are kept in `crates/engine/tests/compaction.proptest-regressions` and replayed on every run.
- **Tombstones.** `a_tombstone_survives_while_an_older_version_sits_in_an_unmerged_run` shows the tombstone is kept while run 1 holds the old value, then dropped by a job that reaches the bottom.

## 9. Read replicas (implemented, M3c: `cirrus_engine::replica`, binary `cirrus-reader`)

A replica is a read-only process that follows the database by polling the manifest. Any number can run; they don't know about each other, the writer or the compactor, and nothing in the store records them.

### 9.1 What a replica reads

- **Only SSTs** referenced by the manifest it holds, in the writer's read order minus the memtables: L0 newest first, then sorted runs newest first, first match wins (§8.1). It shares that code with `Db` (`read.rs`).
- **No WAL tailing** (the MVP; tailing is a stretch goal). A write becomes visible on a replica once the writer's flush commits it to a manifest **and** the replica has refreshed. A replica is therefore a consistent snapshot of the database as of some committed manifest, never a mix of two.
- `Replica::open` loads the newest manifest (or the empty one, version 0, if there is none yet) and opens its SSTs. `refresh` repeats that; `follow` calls `refresh` every `manifest_poll_interval` through the injected `Sleep`.

### 9.2 The version never goes backwards

**Rule:** a refresh adopts a manifest only if its version is **strictly higher** than the one held, and that decision is made again **under the lock that swaps it in**.

**Why both checks are needed.**
- *Before loading SSTs:* a LIST that lags, or a GET that returns an older object, shows a version ≤ the held one. Without the check the replica would swap in the older manifest and serve older data than it already served. It returns `Refresh::Stale { held, seen }` instead and changes nothing.
- *Under the lock:* two refreshes can run concurrently (e.g. `follow` and a caller's explicit `refresh`). Opening SSTs is slow, so the one that loaded `v5` can finish after the one that loaded `v6`. Without the second check it would replace `v6` with `v5`. With it, the slower one returns `Stale` too.

Manifest objects are immutable and their versions are dense, so "higher version" means "newer state": everything a newer manifest drops was compacted into something it adds (§8.1). The version check is all a replica needs; it doesn't compare contents. A GET whose body carries a different version than its key is rejected (`ManifestMismatch`) and nothing changes.

**Errors are not fatal.** A refresh that fails (store unavailable after retries, a corrupt object) leaves the held manifest in place. `follow` reports the error to its callback and polls again after the interval.

### 9.3 Serving while loading, and the dependency on GC

`refresh` opens the next manifest's SSTs (footer, index and bloom: one tail read each, §4.6 of CLAUDE.md) **before** taking the lock, so reads keep running against the held manifest during the load, and the swap itself is a pointer change. Readers for SSTs the new manifest no longer references are then dropped from the replica's set; reads already in flight keep theirs alive (`Arc`). If two refreshes interleave, one can drop a reader the other just opened; that reader is reopened on demand at the cost of one tail read, so it never affects results.

**This depends on GC (M3d) honouring a grace period, measured from the right moment.** A replica on manifest `v` reads the SSTs `v` references. After a compaction commits `v+1`, its inputs are garbage as far as the newest manifest is concerned, but a replica that hasn't refreshed yet still reads them. Nothing in the store tells GC about replicas, so the protection must be time-based, on the store's clock (§5).

**What GC must guarantee (requirement on M3d).** An SST that manifest `u` stopped referencing (it is in `u−1` but not in `u`) may be deleted only once **manifest `u` itself** is older than `gc_grace_period + 1 s` by the store clock, i.e. `store_now − LastModified(manifest u) > grace + 1 s`. Then:

- A replica that refreshes successfully at least once per `gc_grace_period` holds, at any moment, a manifest that was the newest less than `grace` ago. Every SST it references was dropped, if at all, by a manifest younger than `grace`, so none is deleted. The default `manifest_poll_interval` of 1 s against the default grace of 10 min leaves a margin of about 600 polls.
- **The object's own age is not enough** (B-11). CLAUDE.md §4.9 states the age rule as `store_now − object.LastModified`. That protects *fresh* objects (an orphan SST whose manifest commit is still in flight), but a compaction input is usually old already: an SST written an hour ago and compacted away now is older than `grace` the moment it is dropped. Under the object-age rule alone it could be deleted as soon as it leaves the `gc_manifest_retention` window, while a replica that polled one second earlier is still reading it. Retention by manifest **count** doesn't bound this either: a burst of flushes can move the window in less time than a poll interval. M3d must therefore apply **both** ages: the object's (for orphans) and the dropping manifest's (for everything a retained or recent manifest referenced). This conflicts with the letter of CLAUDE.md §4.9 and is flagged for the owner; Phase 4 designs the exact rule.

**A replica that can't refresh for longer than the grace period** (a long partition, a paused process) may find its SSTs gone. Its reads then fail with a store error (`NotFound`); they never return wrong data, because SSTs are immutable and a missing object can't be confused with an empty one. Cached blocks of a deleted SST are still the right bytes for the manifest held. The next successful refresh fixes it. Test: `a_replica_on_an_old_manifest_needs_the_compacted_inputs` deletes compaction inputs early (what a GC without the grace period would do) and shows exactly that.

Not done in the MVP: a replica doesn't measure its own staleness against the grace period (that would need a clock decision like §5's). Operators should alert on repeated refresh errors from `cirrus-reader`.

### 9.4 A replica never writes

A replica only issues LIST, GET and ranged GETs. It never writes a WAL object, a manifest or an SST, and it never bumps an epoch, so it can't fence or disturb the writer or the compactor. Its in-memory block cache is its own; with a shared `BlockCache`, only cache-tier files are written, never the object store.

Test: `a_replica_never_writes` runs open, refresh, follow, get and scan through a spy store that counts every write while the writer flushes and the compactor compacts; the count must stay 0, and the spy must have seen reads.

### 9.5 The process

`cirrus-reader --store local:PATH | s3:BUCKET [--root P] (--get KEY | --scan [--start K] [--end K] | --follow [--poll-ms N])`:
- `--get` prints the value and exits 0, or exits 1 if the key is absent.
- `--scan` prints one `key<TAB>value` line per entry.
- `--follow` polls forever and prints each manifest advance and each refresh error.
- Bad usage exits 64; a store error exits 1.
- Like `cirrus-compactor` (§8.6), the binary supplies only the real store, clock and timers.

### 9.6 Tests

`crates/engine/tests/replica.rs`:
- **Monotone version.** `the_version_never_goes_backwards_when_a_list_lags` (LIST hides newer manifests), `a_get_that_returns_another_manifest_is_rejected_and_nothing_changes` (GET returns another version's body), `a_refresh_overtaken_by_a_newer_one_does_not_go_back` (the slow refresh is held on a gate while a fast one adopts a newer manifest).
- **Serving while loading.** `a_replica_keeps_serving_while_it_loads_the_next_manifest`: with the load of the new SST held on a gate, `get` and `scan` answer from the old manifest.
- **Polling.** `follow_polls_every_interval_and_reports_every_outcome` records every sleep: one poll interval between refreshes, and a failed refresh is reported and followed by the next poll.
- **Never writes.** `a_replica_never_writes`, above.
- **Property test.** `replica_reads_match_the_manifest_it_holds_and_never_go_back`: random puts, deletes, flushes, compactions and refreshes; after every step each replica read must match a model of the writes flushed as of the manifest it holds, and its version must never decrease.

