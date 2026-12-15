# Phase 7: M6, benchmarks, cost model and write-up

## Summary

M6 is done, apart from the AWS run, which needs an account and money (**Needs owner action**).

> **Update, 2026-12-15:** the AWS run has been done. The contract passes 18/18 on AWS S3, and the matrix ran on an `m7gd.xlarge` in us-east-1. The measured chained WAL PUT rate (~34 PUT/s, $441 per month) replaced the 40 ms assumption below, so the break-even is now ≈ 1 055 GB and 10 TB costs ≈ 1/6 of the baseline. See docs/benchmarks.md §Results: YCSB on AWS S3. The rest of this report is kept as written at the time.

- **`cirrus-bench` / `cargo ycsb`:** a YCSB A/B/C/E driver. It measures p50/p99/p99.9 and throughput, with three cache modes (memory, memory + NVMe disk, cold) and a request-counting store wrapper.
- **Runs:** the full 4 × 3 matrix ran against the pinned local MinIO, plus group-commit-interval runs and added-latency runs.
- **Cost model:** compares Cirrus with an EBS gp3 three-replica baseline, with every price sourced and every assumption stated.
- **Docs:** docs/benchmarks.md has the method, setup, results and cost model; README.md is a blog-style write-up; docs/design.md has a new §12 safety index.
- **`cirrus-writer`** now works, with an end-to-end test. The README's "run it" section was run against MinIO, unchanged.

The main finding comes from the cost model. Under load the WAL group commit chains PUTs, so one busy writer costs about $160–650 per month in PUTs on S3, depending on PUT latency, regardless of data size. Cirrus beats the EBS baseline above about 800 GB (worked example), and costs about 1/7 of it at 10 TB.

## Done

| Requirement | How it's met | Evidence |
|---|---|---|
| YCSB A/B/C/E, p50/p99/p999, throughput | `crates/bench/src/{workload,runner}.rs`. Scrambled Zipfian (θ 0.99), closed-loop clients, per-op histograms, separate load / warm-up / timed phases | docs/benchmarks.md §Results, 12 runs, 0 errors |
| Latency by cache level, with `CacheStats` | `CacheMode::{Memory, Disk, Cold}`. The report gives the hit split by tier from the `CacheStats` delta | C reads p50: 14 µs (memory), 52 µs (disk), 4.6 ms (cold) |
| Cost model: requests and bytes per M ops → $ per M ops, vs EBS | `counting.rs` counts every request and byte. `cost.rs` has prices, `wal_puts_per_sec` and `breakeven_gb`, with unit tests | docs/benchmarks.md §Cost model; prices and sources; assumptions table |
| Against local MinIO | `--store minio` (creates bucket `cirrus-bench`) | pinned MinIO `RELEASE.2025-10-15T17-29-55Z` |
| Real AWS run | **Needs owner action**: steps and expected cost (< $1) | docs/benchmarks.md §AWS run |
| Hardware, OS, versions, config, commands | | docs/benchmarks.md §Setup, §Method |
| Blog-style README | `README.md` | |
| Architecture diagram | `docs/architecture.md` (3 Mermaid diagrams; written in Phase 5) | |
| design.md explains why each protocol is safe | Existing §4–§11, plus the new **§12 safety index**: protocol → guarantee → argument → tests. Also the new "flushes chain" paragraph in §6.3 | |
| Binaries runnable from the README against MinIO | `cirrus-writer` implemented (stub replaced) with `--create-bucket`; `cirrus_cli::create_bucket` | run by hand against MinIO (write → takeover + replay + flush → compact + GC → replica scan/get); `crates/cli/tests/writer_bin.rs` (2 tests, `local:`) |
| M6 ticked, §0 says M1–M6 | CLAUDE.md §0, §8, §9 | |

## Design decisions

- **Closed-loop clients.** The simplest honest driver. Its catch is that throughput follows write latency in mixed workloads, which the doc explains next to the numbers.
- **The cost model counts requests, not measured latency,** because request counts carry over from MinIO to S3. The WAL PUT rate, which depends on latency, is modelled explicitly (`wal_puts_per_sec`), and the 40 ms latency assumption gets a sensitivity line. The added-latency runs check the model: at about 615 writes/s with 40 ms of added PUT latency, the writer issued about 19 PUT/s, against a model ceiling of 25.
- **No engine change for the WAL PUT cost.** The chaining behaviour is existing, reviewed engine code (M2) and doesn't affect safety. Changing it would trade latency for cost, which is a product decision. design.md §6.3 and benchmarks.md describe the trade-off and the alternative (flush only on interval or bytes) for the owner to decide.
- **`--create-bucket` is an explicit flag** on `cirrus-writer`, never automatic, so pointing it at a real AWS account can't create a bucket by accident.
- **`--group-commit-ms` in the bench** (default 100 ms, the engine default), so the latency/cost trade-off is measurable.

## Bugs found

None in the engine. The docs fixes:
- docs/bugs.md still said "Found by the simulator: none yet", and claimed the repository wasn't under version control. Both are corrected.

## Mutation testing

No engine logic changed in this phase. The bench and CLI are test harnesses, so they weren't mutation-tested. `cost.rs` arithmetic is pinned by 4 unit tests.

## Full check

See docs/progress/final-audit.md (run on the final tree).

## Not done / Needs owner action

- **AWS S3 run:** follow docs/benchmarks.md §AWS run (bucket + `m7gd.xlarge` in us-east-1, under $1).
- The cost model's S3 PUT latency (40 ms) and space amplification (1.5×) are assumptions until that run measures them.

## Files changed

- New:
  - `crates/bench/src/{cost,counting,env,runner,workload}.rs`
  - `crates/cli/tests/writer_bin.rs`
  - `README.md`
  - `docs/progress/phase-7-M6.md`
- Changed:
  - `crates/bench/{Cargo.toml,src/lib.rs,src/main.rs}`
  - `crates/cli/src/lib.rs` (`create_bucket`)
  - `crates/cli/src/bin/cirrus-writer.rs` (stub replaced)
  - `docs/benchmarks.md`, `docs/design.md` (§6.3, §12, status line), `docs/bugs.md` (stale header)
  - `CLAUDE.md`, `Cargo.lock`

## Suggested commit (do NOT run)

```
git add crates/bench crates/cli/src/lib.rs crates/cli/src/bin/cirrus-writer.rs crates/cli/tests/writer_bin.rs \
        README.md docs/benchmarks.md docs/design.md docs/bugs.md docs/architecture.md docs/progress/phase-7-M6.md Cargo.lock
git commit -m "M6: YCSB benchmarks on MinIO, cost model vs EBS, cirrus-writer, README"
```
