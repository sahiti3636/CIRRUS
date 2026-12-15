# Final audit

Cirrus against the "impressive enough" bar in CLAUDE.md §10, with evidence, limitations, owner actions and interview preparation. Every milestone (M1–M6) is ticked in CLAUDE.md §9. Stretch goals were not started, as instructed.

## CLAUDE.md §10 criteria

| Criterion | Status | Evidence |
|---|---|---|
| A reproducible benchmark table with p50/p99 latency and cost per million ops | **Met, on local MinIO and on AWS S3** | docs/benchmarks.md: 12-run YCSB A/B/C/E × cache-mode matrix with p50/p99/p99.9, throughput, hit rates by tier, and requests and $ per million ops, run on local MinIO and again on AWS S3 from an `m7gd.xlarge` in us-east-1 (2026-12-15), plus 1M-op group-commit runs on S3; a cost model vs a 3-replica EBS gp3 baseline (100 GB / 1 TB / 10 TB) using the measured S3 WAL PUT rate, break-even ≈ 1 055 GB. Hardware, versions, commands and raw output (`docs/results/aws-2026-12-15/`) are recorded |
| ≥ 1M simulated seeds passing with all fault types enabled | **Met (2M)** | `cargo sim --seeds 1000000 --jobs 10 --chunk 500`: 1 000 000 ran, 0 failed, 361.7 s on an M3 Pro (docs/progress/phase-6-M5.md); plus CI's `deep` job, 1 000 000 more (2 971 000 000 …), 0 failed, 870.5 s on GitHub's runner. Fault types: docs/design.md §11.4. Every type is on in a share of seeds (swarm testing), not all at once in every seed |
| A bug log with real, non-trivial bugs the simulator caught | **Met** | docs/bugs.md **B-14** (dirty reads on the writer: a seen value could vanish) and **B-15** (a writer paused between epoch bump and WAL fence owned the WAL behind a newer writer). Both are real protocol bugs in reviewed code. Also S-1…S-4 (simulator bugs) and B-1…B-13 from design review, mutation testing and the live MinIO run |
| Design docs that explain *why* each protocol is safe | **Met** | docs/design.md §4 (fencing), §5 (GC clock, +1 s proof), §6 (manifest CAS, open, flush, durable reads), §7 (cache), §8 (compaction order and commit), §9 (replicas), §10 (GC), §11 (simulator); **§12 safety index** maps each protocol to its guarantee, argument and tests. Diagrams: docs/architecture.md |
| Stands up to a 45-minute deep dive | Prepared | 10 questions with answers below; README.md as the overview |

## Final full check (on the finished tree)

Run on 2026-12-14, Apple M3 Pro, macOS 15.7.5, rustc 1.85.0, with the pinned MinIO up for the live suites (then stopped; `pgrep -fl "minio server"` found nothing).

| Step | Result |
|---|---|
| `cargo fmt --check` | clean |
| `cargo clippy --workspace --all-targets -- -D warnings` | clean |
| `cargo clippy -p cirrus-storage -p cirrus-cli -p cirrus-bench --all-targets --features cirrus-storage/s3,cirrus-cli/s3,cirrus-bench/s3 -- -D warnings` | clean |
| `cargo nextest run --workspace` | 384 passed |
| `PROPTEST_CASES=10000 cargo nextest run --workspace --release` | 384 passed |
| `cargo sim --regression` | 9 seeds, 0 failed, each deterministic |
| `cargo sim --seeds 10000` | 10 000 ran, 0 failed (3.7 s) |
| `cargo sim --seed S --check-determinism` for S = 1, 0xDEADBEEF, 0x1c4f, 999999 | all deterministic |
| Live MinIO contract: `CIRRUS_TEST_S3_ENDPOINT=… cargo nextest run -p cirrus-storage --features s3 --run-ignored only` | 18 passed |
| `cargo nextest run -p cirrus-storage --features s3` (mocks) | 86 passed, 18 skipped |
| `cargo nextest run -p cirrus-cli --features s3 --run-ignored only` (live) | 2 passed |
| Earlier in Phase 6: `cargo sim --seeds 1000000` | 1 000 000 ran, 0 failed (361.7 s) |

## Limitations (honest list)

- **One AWS S3 run, small.** The contract suite (18/18) and the YCSB matrix ran on AWS S3 once, on 2026-12-15, from one instance in one AZ, with 100 MB of data. The contract checks outcomes, so it doesn't show whether AWS returned 409 `Conflict` on the racing writes; the engine's handling of 409 is still covered by the simulator and the mocked-HTTP adapter tests. 100 000-operation B and E runs proved too short on S3 and were repeated at 1 000 000.
- **WAL PUT cost.** Under load the group commit chains PUTs: measured on AWS S3, about 34 PUT/s per busy writer (one every ~29 ms), around $441 per month regardless of data size. This makes Cirrus more expensive than the EBS baseline below about 1 055 GB (docs/benchmarks.md §Cost model). An interval-only flush mode would cut that cost; it was considered and not implemented (owner action 5).
- **Replica freshness.** Replicas see only flushed SSTs (no WAL tailing): data reaches replicas only after a memtable flush (64 MiB by default) or an explicit `cirrus-writer --flush`.
- **No snapshots.** Compaction drops shadowed versions; adding snapshots would need §8.4 revisited.
- **Simulator reach** (design.md §11.10):
  - races with no `.await` in their window can't be scheduled (covered by real-thread tests instead, e.g. B-8);
  - runs are 15–40 s of virtual time, so long-term shapes (many runs, big SSTs) aren't explored;
  - one database, small values;
  - no weak-consistency store mode.
- **Timing assumption in GC** (design.md §10.4): process clocks must not run slower than real time by more than a factor of `grace / commit_deadline` (2 by default). Clock offsets don't matter.
- **Liveness, not safety, under B-15's pattern.** A paused stale opener still fences the newer writer, which stops and must be restarted by a supervisor. There is no built-in supervisor outside the simulator.
- **Seed `0x9`** in the regression file: its root cause wasn't isolated. It has passed since the simulator fixes S-1…S-3, and the file says so.
- **Benchmarks are small:** 100 000 records (100 MB). On MinIO, the client, engine and MinIO share one laptop's 11 cores, and the disk-tier p99.9 includes macOS file-I/O contention. On S3, one 4-vCPU instance runs the client, writer and compactor.
- **Credentials:** `S3Config` takes static keys. Instance roles and SSO profiles aren't wired in.

## Needs owner action

1. **Commit everything** (the file list is in the final message of this session and in each phase report). Nothing was committed or pushed.
2. ~~AWS S3 run~~ **Done (2026-12-15).** Contract 18/18 on AWS S3; YCSB matrix and 1M-op group-commit runs on an `m7gd.xlarge` in us-east-1, all 0 errors; the cost model now uses the measured WAL PUT rate (docs/benchmarks.md §Results: YCSB on AWS S3). Check that the instance, bucket and IAM user were deleted.
3. ~~Verify the `--source` and `--docker` modes~~ **Done (2026-12-15).** Both build the pinned commit (`9e49d5e7a648`, go1.24.8) and pass the live contract (18/18) and CLI (2/2) tests: `--source` with Homebrew Go on macOS arm64, `--docker` as a linux/arm64 image. All three modes are now verified.
4. ~~Enable CI~~ **Done.** All jobs pass. The first `deep` run swept another 1 000 000 seeds (2 971 000 000 …) with 0 failures in 870.5 s. So 2 000 000 distinct seeds have now passed, half of them on the laptop and half in CI.
5. ~~Decide on the WAL flush policy~~ **Decided (2026-12-15): keep chained flushing; no interval-only mode.** Chained gives ~55 ms writes on S3. Interval-only would cap a writer at 10 PUT/s (≈ $130 instead of ≈ $441 per month in the cost model) for roughly 80–130 ms writes. The saving matters mainly for deployments with many small write-heavy databases, which this project doesn't target. It would be a ~10-line change in `WalWriter::run_group_commit` behind a `WalOptions` setting, with no protocol change; the tradeoff is documented in docs/benchmarks.md §Cost model.

## Interview questions

1. **How do you get a single writer without ZooKeeper or Raft?**
   WAL ids are dense and every WAL PUT is create-only (`If-None-Match: *`). A new writer bumps `writer_epoch` in the manifest, then creates an empty fencing object at `max(listed, replay_after_wal_id) + 1`. The old writer never skips an id. So the first id it would write at or above the fence is exactly the fence, where its create fails. Every write it acknowledged is below the fence and gets replayed. The subtle case: an acknowledgement can happen *after* the fence exists, which is safe because of id order, not time order. → design.md §4.1–§4.2, §6.1.

2. **A PUT times out. Did it happen?**
   Maybe. Every object carries a write token in its header. A retry that gets 412 reads the header back: our token means our earlier attempt landed (success), a foreign one means fenced. A writer resends exactly the same bytes at the same id until resolved (I2). → design.md §4.1 I2–I3; simulator faults "ambiguous applied / not applied" (§11.4).

3. **Why is GC allowed to use only the object store's clock? And why +1 s?**
   Process clocks are skewed (the simulator skews them by up to a day). A GC with a fast clock would delete objects a lagging reader still needs. GC overwrites a probe object and uses its `LastModified` as "now", so both timestamps come from one clock. `LastModified` has 1 s resolution, so an age measured as `> grace` could really be up to 1 s less; the margin makes `> grace + 1 s` imply a real age `> grace`. → design.md §5, §5.1, §10.1.

4. **GC deletes an "orphan" SST, and then a slow flush commits a manifest that references it. How is that prevented?**
   Two mechanisms:
   - Commits may reference only SSTs whose upload started within `commit_deadline`, which is below the grace period.
   - GC commits a fencing copy of the manifest before deleting.

   A commit whose deadline check ran before the fence targets a version that now exists, loses the CAS, rebases, and re-runs the check, which then fails. No pause bound is needed, only a clock-rate assumption. → design.md §10.4 (B-12).

5. **Your manifest CAS is "create `v+1` if absent". What breaks when GC deletes old manifests?**
   A stale committer whose target `v+1` was deleted would *re-create* it, and "succeed" at a version nobody reads. So the commit HEADs its base after the create. GC deletes in ascending order, so a missing base means the create was a revival, and the commit rebases instead. → design.md §10.3 (B-13).

6. **How does a retried flush or compaction know whether it already applied?**
   Through monotone markers, never presence. `flushed_seq` for writer flushes, `last_compaction_id` for compactions. Presence checks fail because compaction moves SSTs out of L0 (B-6). For the compactor, the epoch is checked *before* the marker, so that a zombie can't mistake a newer compactor's job for its own. → design.md §6.2, §8.3; bugs.md B-6.

7. **Why can a compaction only merge the oldest L0 SSTs plus the newest sorted runs?**
   Reads stop at the first match in the order memtables → L0 newest-first → runs newest-first. Replacing a contiguous segment of that order at the L0/run boundary with one run in the same place preserves every relative order. Any other choice can put an older version above a newer one. → design.md §8.1.

8. **What was B-14, and why didn't unit tests find it?**
   Reads on the writer saw memtable records whose WAL PUT wasn't confirmed yet. If the writer was then fenced, a value someone had read vanished. A unit test even asserted that behaviour as "read-your-writes". The simulator's model applies the rule "an observed maybe-write must not vanish", and that caught it. The fix: read at a durable snapshot, `max(highest confirmed WAL batch seq, flushed_seq)`. → design.md §6.4; bugs.md B-14.

9. **What was B-15?**
   Opening is two requests: epoch CAS, then WAL fence. A writer paused between them could resume after a newer writer had opened completely, fence the WAL above it, and then acknowledge writes it could never flush, while the newest-epoch writer served reads missing them. The fix is step 2b: after fencing, re-read the manifest and give up unless the epoch is still ours. → design.md §6.1; bugs.md B-15; scenario test.

10. **How do you know the simulator's checkers would catch anything?**
    Negative controls: six known protocol bugs were re-introduced one at a time.
    - B-14 failed 12 of 10k seeds.
    - B-11 failed 22.
    - Deleting fences failed 9 370.
    - B-13 failed 11, after a revival checker was added; it failed 0 before that, a gap the controls revealed.
    - B-15 and the fence floor were caught by scripted scenarios.

    Determinism is checked by comparing trace hashes with logging on and off. Known limit: races without an `.await` can't be scheduled. B-8 is guarded by a real-thread stress test instead. → design.md §11.7, §11.9, §11.10.

Bonus, likely in a cost discussion: **when is S3 not cheaper?** For small databases with steady writes. WAL PUTs are a fixed per-writer cost (≈ $441 per month at the ~29 ms chained PUT measured on AWS S3), and per-GB savings only cover it above about 1 055 GB in the worked example. → docs/benchmarks.md §Cost model.
