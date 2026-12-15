# Benchmarks

YCSB-style benchmarks of Cirrus against a local MinIO, and a cost model for real S3 compared with an EBS-backed baseline (CLAUDE.md §7.9, M6). Each result lists the hardware, software and config it ran on, and the exact command that reproduces it.

**Read this first.** The first set of runs uses the pinned MinIO on the same laptop, where a request takes about 1 ms instead of S3's tens of milliseconds, so throughput and write latency there are much better than on S3. §Results: YCSB on AWS S3 repeats the matrix on real S3 from an EC2 instance; use those numbers for latency and throughput. Block-read counts per op are the same on both (§What S3 changes), and the cost model uses the measured S3 WAL PUT rate.

## Setup

| | |
|---|---|
| Machine | Apple M3 Pro (11 cores), 18 GB RAM, internal NVMe SSD (APFS) |
| OS | macOS 15.7.5 (Darwin 24.6.0) |
| Rust | 1.85.0 (`rust-toolchain.toml`), `--release` |
| Object store | MinIO `RELEASE.2025-10-15T17-29-55Z` (commit `9e49d5e7a648`), the pinned build; `scripts/s3-test-server.sh`, single node, single drive, on the same machine |
| Crates | tokio 1.54.1, aws-sdk-s3 1.96.0, crc32c 0.6.9, prost 0.13.5 |
| Date | 2026-12-14 |

Engine config (all defaults unless stated):
- 64 MiB memtable;
- 64 KiB blocks and 10-bit bloom filters;
- group commit every 100 ms or at 4 MiB;
- size-tiered compaction with the default policy.

## Method

The driver is `cirrus-bench` (`cargo ycsb`; code in `crates/bench/`).

**Workloads** follow YCSB's core mixes:

| Mix | Operations | Key distribution |
|---|---|---|
| A | 50% read, 50% update | scrambled Zipfian, θ = 0.99 |
| B | 95% read, 5% update | scrambled Zipfian, θ = 0.99 |
| C | 100% read | scrambled Zipfian, θ = 0.99 |
| E | 95% scan, 5% insert | scans start at Zipfian keys, length uniform in 1–100; inserts take new keys |

Keys are `user{:012}`. Values are 1 000 random bytes, so they don't compress.

**Each run:**
1. **Load.** 1 024 concurrent writers put 100 000 records; each put waits until it is durable. Then everything is flushed to SSTs and compacted until there's nothing left to do. The timed run therefore reads SSTs through the block cache, not the memtable.
2. **Open.** A fresh `Db` opens the database: epoch bump, WAL fence, replay. It uses the chosen block cache, with group commit and memtable flushes running in the background. Write workloads also run a compactor in the same process.
3. **Warm up.** 20 000 operations.
4. **Time.** 100 000 operations from **64 closed-loop clients**, each timed individually. Closed loop means a client waits for each reply before sending the next request. So when writes are slow, throughput falls too: that is how B and E below lose throughput when updates wait 100 ms.

**Cache modes:**

| Mode | Cache |
|---|---|
| `memory` | 8 GiB memory-only block cache, larger than the data set |
| `disk` | 8 MiB of memory in front of a `LocalDisk` cache on the internal SSD. The disk tier is emptied at start and filled during the warm-up. Every disk read is checksum-verified (docs/design.md §7) |
| `cold` | no block cache, so every data block is a ranged GET. Each SST's index and filter stay in memory, as they always do once the SST is open |

**What is counted.** A counting wrapper around the store records every request and its bytes during the timed run only, background work included: WAL PUTs, flushes, compaction and manifest commits. `CacheStats` gives the hit rates by tier. The tables report p50, p99 and p99.9 per operation type.

**Commands:**
```sh
scripts/s3-test-server.sh &      # pinned MinIO
cargo build --release -p cirrus-bench --features s3
for w in a b c e; do for c in memory disk cold; do
  target/release/cirrus-bench --workload $w --cache $c --store minio
done; done
# group-commit interval
target/release/cirrus-bench --workload b --cache disk --store minio --group-commit-ms 10   # and 30; also workload e
# added latency (§Added latency)
target/release/cirrus-bench --workload a --cache memory --store minio --latency-ms 20,40   # and disk, cold; also workload c
```

## Results: YCSB on local MinIO

100 000 records × 1 KB, 100 000 timed operations, 64 clients. Latencies are in µs. "Store" is the share of block reads that went to MinIO.

| Workload | Cache | ops/s | Read p50 | Read p99 | Read p99.9 | Write p50 | Write p99 | Write p99.9 | Hits: mem / disk / store |
|---|---|---|---|---|---|---|---|---|---|
| A | memory | 44 127 | 6 | 126 | 668 | 1 474 | 5 530 | 110 794 | 98.9 / 0 / 1.1 % |
| A | disk | 33 885 | 6 | 226 | 11 158 | 1 487 | 108 129 | 110 716 | 9.0 / 90.0 / 1.0 % |
| A | cold | 22 187 | 5 | 2 479 | 9 634 | 2 291 | 107 361 | 110 397 | 0 / 0 / 100 % |
| B | memory | 54 651 | 9 | 156 | 336 | 2 350 | 112 088 | 115 001 | 100 / 0 / 0 % |
| B | disk | 9 171 | 6 | 851 | 1 954 | 103 307 | 116 997 | 120 463 | 9.7 / 89.8 / 0.5 % |
| B | cold | 9 567 | 3 | 10 595 | 17 829 | 78 896 | 104 129 | 106 457 | 0 / 0 / 100 % |
| C | memory | 456 507 | 14 | 139 | 343 | — | — | — | 99.9 / 0 / 0.1 % |
| C | disk | 113 100 | 52 | 1 311 | 104 681 | — | — | — | 35.8 / 63.4 / 0.8 % |
| C | cold | 11 643 | 4 555 | 17 959 | 32 026 | — | — | — | 0 / 0 / 100 % |
| E (scan / insert) | memory | 82 032 | 53 | 257 | 433 | 5 970 | 111 658 | 118 051 | 100 / 0 / 0 % |
| E | disk | 9 301 | 167 | 1 675 | 10 737 | 99 939 | 125 163 | 131 562 | 47.3 / 52.2 / 0.5 % |
| E | cold | 5 437 | 8 542 | 25 911 | 37 393 | 41 985 | 105 641 | 111 002 | 0 / 0 / 100 % |

Store requests per million operations, and their S3 list price (§Cost model):

| Workload | Cache | Class A (PUT, LIST) per M ops | Class B (GET, HEAD) per M ops | S3 request $ per M ops |
|---|---|---|---|---|
| A | memory / disk / cold | 16 295 / 16 435 / 17 035 | 1 410 / 1 040 / 123 409 | 0.08 / 0.08 / 0.13 |
| B | memory / disk / cold | 1 951 / 1 140 / 1 110 | 160 / 170 / 416 713 | 0.01 / 0.01 / 0.17 |
| C | memory / disk / cold | 0 / 0 / 0 | 50 / 70 / 789 543 | 0.00 / 0.00 / 0.32 |
| E | memory / disk / cold | 2 271 / 1 120 / 6 572 | 10 / 100 / 1 574 264 | 0.01 / 0.01 / 0.66 |

The data set occupied 205–266 MB in the bucket at the end of each run, against 100 MB of logical data. That includes WAL objects and compaction inputs that GC (not run during benchmarks) would delete.

### What the numbers say

- **Read latency follows the cache tier.** Point reads (C):
  - from memory: 14 µs p50;
  - from the checksummed disk tier: 52 µs p50, 1.3 ms p99;
  - straight from the store: 4.6 ms p50, even on a local MinIO.

  In mixed workloads, cold-mode reads still show single-digit µs p50s. Under a Zipfian key choice most reads hit keys updated recently, which are still in the memtable. The p99 shows the store reads.
- **One block GET per cold read.** C cold: 78 929 ranged GETs for 99 968 reads, 0.79 per read; the rest are bloom-filter negatives and memtable hits. Each GET is a whole 64 KiB block, so cold reads move about 64 KB per lookup. That's the price of S3-friendly block sizes.
- **The disk tier absorbs nearly all misses.** Over 99% of block reads are served locally in `disk` mode. The disk tier's p99.9 (11–105 ms) comes from macOS file I/O contention while the cache fills during the run; it is a property of this laptop setup, not of the cache design.
- **Write latency is bimodal, set by group commit** (docs/design.md §6.3):
  - **Busy writer (A, and B/E in memory mode):** WAL PUTs chain back to back, so a write waits about one PUT, 1.5–2.3 ms p50 on MinIO.
  - **Writer mostly idle between ticks** (B/E with slower reads, where 64 closed-loop clients produce few writes): a write waits for the next 100 ms tick, and p50 is about 100 ms. That lowers throughput, because clients block on their updates.

  Shorter intervals trade PUTs for latency (next table).
- **Writes dominate request cost.** C costs nothing in requests once warm. A's 16 000 class-A requests per million operations are almost all WAL PUTs: at 44k ops/s on MinIO the writer issues ~700 PUTs per second. On real S3, where a PUT takes tens of ms, the chained-PUT rate is much lower per second, and so much lower per op (§Cost model).

### Group-commit interval (workloads B and E, `disk` cache)

| Interval | Workload | ops/s | Write p50 µs | Write p99 µs | Class A per M ops |
|---|---|---|---|---|---|
| 100 ms (default) | B | 9 171 | 103 307 | 116 997 | 1 140 |
| 30 ms | B | 77 217 | 10 792 | 33 598 | 2 301 |
| 10 ms | B | 85 890 | 10 797 | 27 337 | 2 261 |
| 100 ms (default) | E | 9 301 | 99 939 | 125 163 | 1 120 |
| 30 ms | E | 34 117 | 26 044 | 49 436 | 1 631 |
| 10 ms | E | 36 939 | 22 821 | 59 037 | 2 631 |

A shorter interval cuts write latency about tenfold, and through the closed loop it raises throughput, at about twice the WAL PUTs per operation. The 10 ms and 30 ms rows are close. At these rates the writer is busy enough that flushes chain, and the interval matters less than the PUT time.

### Added latency

The same runs, but with `--latency-ms 20,40`: the counting wrapper sleeps 20 ms before every read request (GET, ranged GET, HEAD, LIST) and 40 ms before every PUT or DELETE, on top of MinIO's own time. This is a model of in-region S3, **not a measurement of it**; §Results: YCSB on AWS S3 has the measurement. Latencies are in µs.

| Workload | Cache | ops/s | Read p50 | Read p99 | Write p50 | Write p99 | Class A per M ops | Class B per M ops |
|---|---|---|---|---|---|---|---|---|
| A | memory | 1 229 | 31 | 358 | 94 664 | 151 949 | 15 775 | 1 881 |
| A | disk | 1 243 | 30 | 831 | 94 383 | 151 813 | 16 405 | 1 781 |
| A | cold | 1 336 | 28 | 29 274 | 88 170 | 100 619 | 17 266 | 122 869 |
| C | memory | 273 339 | 9 | 574 | — | — | 0 | 80 |
| C | disk | 154 501 | 43 | 439 | — | — | 0 | 90 |
| C | cold | 2 953 | 22 860 | 30 989 | — | — | 0 | 783 441 |

- **With a warm cache, read latency doesn't depend on the store.** C from memory or disk is unchanged. Cold reads cost one store round trip: 22.9 ms p50 for a 20 ms GET.
- **Writes cost about two PUT latencies.** A write arrives while a PUT is in flight, waits for it to finish, then rides the next one: 94 ms p50 with 40 ms PUTs. With 64 closed-loop clients, half of them waiting on writes, A's throughput drops to about 1 200 ops/s. More clients would raise it, since one PUT carries any number of records.
- **The WAL PUT model checks out.** In A, about 615 writes/s produced about 19.4 PUT/s (15 775 class-A requests per M ops × 1 229 ops/s). The model's ceiling for chained 40 ms PUTs is 25/s. The rest of the gap is the extra time each flush spends outside the PUT.
- **Request counts per op barely move with latency.** Cost per op is a property of the workload and cache, not of the store's speed, apart from the WAL rate discussed below.

## Cost model

Prices are AWS list prices for us-east-1, checked on 2026-12-14. The constants are in `crates/bench/src/cost.rs`, and its unit tests pin the arithmetic.

| Item | Price | Source |
|---|---|---|
| S3 Standard PUT, COPY, POST, LIST (class A) | $0.005 per 1 000 | aws.amazon.com/s3/pricing |
| S3 Standard GET, HEAD (class B) | $0.0004 per 1 000 | aws.amazon.com/s3/pricing |
| S3 DELETE | free | aws.amazon.com/s3/pricing |
| S3 Standard storage (first 50 TB) | $0.023 per GB-month | aws.amazon.com/s3/pricing |
| S3 → EC2 transfer in the same region | free | aws.amazon.com/s3/pricing |
| EBS gp3 storage (3 000 IOPS, 125 MiB/s included) | $0.08 per GB-month | aws.amazon.com/ebs/pricing |
| EBS gp3 IOPS above 3 000 | $0.005 per IOPS-month | aws.amazon.com/ebs/pricing |
| Cross-AZ transfer, per GB, each direction | $0.01 | AWS EC2 data-transfer pricing (assumption: list price, no discounts) |

Secondary sources cross-checked: cloudian.com/blog/5-components-of-aws-s3-storage-pricing/ and usage.ai/blogs/aws/s3-pricing/.

### The two systems compared

- **Cirrus.**
  - One writer, one compactor (with GC) and two read replicas, all in one region.
  - The bill covers S3 storage plus requests.
  - Compute is left out. Both setups need roughly the same instances, and the comparison is about the storage layer.
- **EBS baseline.**
  - A conventional replicated LSM store (RocksDB-on-EBS style): three replicas, one per AZ, each with its own gp3 volume provisioned at 2× the data (50% full, to leave room for compaction).
  - Writes are replicated from the leader to the two followers across AZs.
  - The 3 000 IOPS included with gp3 are assumed to be enough.
  - Compute is again left out.

### Assumptions (stated, not measured)

| Assumption | Value | Why |
|---|---|---|
| Cirrus space amplification on S3 | 1.5× | Size-tiered runs plus objects inside the 10 min GC grace period. The benchmarks didn't run GC, so their 2–2.7× is an upper bound |
| Chained WAL PUT rate | 34 PUT/s (one PUT every ~29 ms) | **Measured** on AWS S3 (§Results: YCSB on AWS S3: A, and B/E at 10 ms). Before that run the model assumed 40 ms (25 PUT/s). Lower latency means *more* chained PUTs |
| Load | 2 000 ops/s around the clock, B mix (5% writes, so 100 writes/s), 1 KB values | A moderate production load |
| Cache | disk mode, measured store-read rate (170 class-B per M ops) | The design point: hot data on local NVMe |
| Replica polling | 2 replicas, 1 LIST + 1 GET per second each | `ReplicaOptions` default poll interval |
| GC | 1 run per minute: probe PUT + HEAD, 3 LISTs | `cirrus-compactor --gc` default interval |

### WAL PUT rate

The group-commit loop flushes on every tick, then keeps flushing while writes are pending (docs/design.md §6.3). Rate of one writer, `cost::wal_puts_per_sec`:
- if writes arrive faster than one per PUT: `1 / put_latency`;
- otherwise: at most `1 / interval`.

At 100 writes/s and the measured ~29 ms PUT cycle, flushes chain: **34 PUT/s, $441 per month**. This one line dominates Cirrus's bill at small sizes, and it doesn't depend on data size. (With the 40 ms assumed before the AWS run it was 25 PUT/s, $324.) Flushing only on the interval would cap it at 10 PUT/s, $130 per month, at the price of about 100 ms write latency. The AWS runs also show the default 100 ms interval lowering the rate in a closed loop: B and E issued 23 PUT/s at 100 ms against 34 at 10 ms, because a flush that finds nothing pending goes back to sleep for a whole tick. The 34 PUT/s used here is the busy-writer case.

### A month at 2 000 ops/s

| Item | Cirrus, 100 GB | Cirrus, 1 TB | Cirrus, 10 TB |
|---|---|---|---|
| WAL PUTs (34/s, measured) | $440.64 | $440.64 | $440.64 |
| Block GETs (170 per M ops × 5 184 M ops) | $0.35 | $0.35 | $0.35 |
| Replica polls (2 × (LIST + GET) per second) | $28.00 | $28.00 | $28.00 |
| GC (per minute) | ≈ $1 | ≈ $1 | ≈ $1 |
| Flush and compaction PUTs | < $1 | < $1 | < $1 |
| S3 storage (1.5× × $0.023) | $3.45 | $34.50 | $345.00 |
| **Total** | **≈ $474** | **≈ $505** | **≈ $815** |

| Item | EBS, 100 GB | EBS, 1 TB | EBS, 10 TB |
|---|---|---|---|
| gp3 storage (3 × 2× data × $0.08) | $48.00 | $480.00 | $4 800.00 |
| Cross-AZ replication of writes (100 writes/s × 1.1 KB ≈ 285 GB/month × 2 followers × 2 sides × $0.01) | $11.40 | $11.40 | $11.40 |
| **Total** | **≈ $59** | **≈ $491** | **≈ $4 811** |

**Break-even:** S3 saves 3 × 2 × $0.08 − 1.5 × $0.023 = $0.4455 per GB-month, and Cirrus's fixed request cost is about $470 per month. So Cirrus is cheaper above about **1 055 GB** (`cost::breakeven_gb`), and at 10 TB it costs about 1/6 of the baseline. With interval-only flushing, the fixed cost drops to about $160 and break-even to about 360 GB. (With the 40 ms PUT assumed before the AWS run, these were $354 and 790 GB.)

**Cost per million operations** at 2 000 ops/s (5 184 M ops per month):

| | 100 GB | 1 TB | 10 TB |
|---|---|---|---|
| Cirrus | $0.091 | $0.097 | $0.157 |
| EBS baseline | $0.011 | $0.095 | $0.928 |

**Where this goes wrong:**
- **Cold reads are expensive.** Without the cache, the same load makes 416 713 GETs per million ops, about $864 per month for B. The disk tier makes them nearly free. Size it for the working set.
- **More writers mean more WAL cost.** The $441 is per active writer, that is, per database. Many small databases each pay it; that is where an interval-only mode (considered, not implemented: docs/progress/final-audit.md) would matter.
- **More write throughput costs almost nothing extra** once flushes chain: the PUT rate is capped by PUT latency, and each PUT just carries more records.

## Results: YCSB on AWS S3

Run on 2026-12-15 on real S3, in the same region as the client. The matrix and the flags are the same as §Results: YCSB on local MinIO, apart from `--store s3:<bucket>`. Raw output: `docs/results/aws-2026-12-15/`.

| | |
|---|---|
| Instance | EC2 `m7gd.xlarge` (4 vCPU Graviton3 / Neoverse-V1, 16 GB RAM), us-east-1c, on demand |
| Disk cache | the instance's local NVMe (220 GB, ext4); the checkout and `target/bench-cache` live on it |
| OS | Ubuntu 24.04.5 LTS, kernel 7.0.0-1021-aws |
| Rust | 1.85.0, `--release`, commit `f06eabe` |
| Object store | S3 Standard, general-purpose bucket in us-east-1, default settings (no versioning, SSE-S3); `CIRRUS_S3_ENDPOINT` unset, so virtual-hosted requests to AWS |
| Credentials | an IAM user whose inline policy allows only `ListBucket`, `CreateBucket` (the contract tests call it on the existing bucket), `GetObject`, `PutObject` and `DeleteObject` on that one bucket |

**Store contract on AWS.** The 18 live contract cases (docs/design.md §3) pass against AWS S3: `CIRRUS_TEST_S3_ENDPOINT=https://s3.us-east-1.amazonaws.com cargo nextest run -p cirrus-storage --features s3 --run-ignored only` → 18 passed (`contract-aws.txt`). That includes `racing_creates_have_exactly_one_winner` and `racing_if_match_writers_have_exactly_one_winner`, the properties writer fencing and manifest CAS rest on. `S3Store` is now verified on AWS S3 as well as on the pinned MinIO.

### The matrix

100 000 records × 1 KB, 100 000 timed operations, 64 clients. Latencies are in µs. Every run: exit 0, 0 errors.

| Workload | Cache | ops/s | Read p50 | Read p99 | Read p99.9 | Write p50 | Write p99 | Write p99.9 | Hits: mem / disk / store |
|---|---|---|---|---|---|---|---|---|---|
| A | memory | 2 082 | 5 | 37 | 25 798 | 53 751 | 127 164 | 284 621 | 99.1 / 0 / 0.9 % |
| A | disk | 2 048 | 3 | 76 | 27 486 | 55 526 | 124 639 | 132 784 | 8.7 / 90.3 / 1.1 % |
| A | cold | 1 897 | 4 | 35 051 | 74 436 | 56 828 | 92 188 | 134 040 | 0 / 0 / 100 % |
| B | memory | 8 208 | 2 | 24 | 36 | 132 245 | 145 887 | 172 198 | 100 / 0 / 0 % |
| B | disk | 13 045 | 2 | 71 | 102 | 58 554 | 133 115 | 136 058 | 9.7 / 90.1 / 0.2 % |
| B | cold | 4 410 | 3 | 44 237 | 116 282 | 47 656 | 95 638 | 118 330 | 0 / 0 / 100 % |
| C | memory | 351 417 | 10 | 27 | 53 | — | — | — | 99.9 / 0 / 0.1 % |
| C | disk | 139 655 | 32 | 82 | 55 279 | — | — | — | 36.4 / 63.3 / 0.2 % |
| C | cold | 2 571 | 24 164 | 56 649 | 233 448 | — | — | — | 0 / 0 / 100 % |
| E (scan / insert) | memory | 14 359 | 56 | 116 | 137 | 57 415 | 148 344 | 156 144 | 100 / 0 / 0 % |
| E | disk | 14 608 | 94 | 217 | 1 834 | 60 407 | 147 555 | 156 752 | 49.4 / 50.5 / 0.1 % |
| E | cold | 1 048 | 55 991 | 125 518 | 294 311 | 53 650 | 233 433 | 633 778 | 0 / 0 / 100 % |

**B and E runs of 100 000 operations are too short on S3** (5–12 s, a few hundred WAL PUTs), so one slow stretch of PUTs moves the whole run: B with a memory cache came out *slower* than with a disk cache, with a 132 ms write p50. The next table repeats B and E at 1 000 000 operations; use those numbers for B and E.

| Workload | Cache | Interval | ops/s | Write p50 | Write p99 | Read / scan p50 | Read / scan p99 | Class A per M ops | PUT/s |
|---|---|---|---|---|---|---|---|---|---|
| B | memory | 100 ms | 17 968 | 56 570 | 134 522 | 2 | 30 | 1 680 | 29.2 |
| B | disk | 100 ms | 15 203 | 58 169 | 155 530 | 2 | 64 | 1 578 | 23.0 |
| B | disk | 30 ms | 19 982 | 57 609 | 104 847 | 2 | 61 | 1 640 | 31.8 |
| B | disk | 10 ms | 20 453 | 56 775 | 97 085 | 2 | 63 | 1 703 | 33.9 |
| E | disk | 100 ms | 15 651 | 59 423 | 156 231 | 91 | 208 | 1 525 | 22.9 |
| E | disk | 30 ms | 19 509 | 54 907 | 122 355 | 93 | 213 | 1 737 | 32.9 |
| E | disk | 10 ms | 20 731 | 54 809 | 98 008 | 91 | 209 | 1 718 | 34.7 |

1 000 000 timed operations after 50 000 warm-up (`--ops 1000000 --warmup 50000`); latencies in µs; "PUT/s" is all PUTs divided by the run time. About 50 MB of writes per run don't fill the 64 MiB memtable, so nearly every PUT is a WAL PUT.

Store requests per million operations (100 000-operation runs), with MinIO's from §Results: YCSB on local MinIO in brackets:

| Workload | Cache | Class A per M ops | Class B per M ops | S3 request $ per M ops |
|---|---|---|---|---|
| A | memory / disk / cold | 16 715 / 16 845 / 17 726 (16 295 / 16 435 / 17 035) | 1 591 / 1 741 / 123 930 (1 410 / 1 040 / 123 409) | 0.08 / 0.08 / 0.14 |
| B | memory / disk / cold | 1 090 / 1 831 / 7 092 (1 951 / 1 140 / 1 110) | 270 / 170 / 408 961 (160 / 170 / 416 713) | 0.01 / 0.01 / 0.20 |
| C | memory / disk / cold | 0 / 0 / 0 (0 / 0 / 0) | 60 / 50 / 785 121 (50 / 70 / 789 543) | 0.00 / 0.00 / 0.31 |
| E | memory / disk / cold | 1 801 / 1 791 / 19 046 (2 271 / 1 120 / 6 572) | 70 / 60 / 1 593 450 (10 / 100 / 1 574 264) | 0.01 / 0.01 / 0.73 |

### What S3 changes, and what it doesn't

- **Block-read counts carry over exactly.** Cold class-B requests per op are within 2% of MinIO's in every workload (C: 785 121 vs 789 543). So everything the cost model takes from request counts holds on S3.
- **WAL PUT counts per op do not carry over when throughput changes.** A chained writer issues a roughly fixed number of PUTs *per second*, so PUTs *per op* rise as throughput falls: B cold ran at 4 410 ops/s and spent 7 092 class-A requests per M ops, against 1 110 on MinIO at 9 567 ops/s. This is the WAL PUT model of §Cost model at work, not a change in the engine's behaviour.
- **An S3 PUT of a WAL object takes about 29 ms in a chain.** Busy writers (A; B and E at 10 ms) issue 34–35 PUT/s. A write waits for the PUT in flight and then rides the next one, so write p50 is about two PUTs: 54–58 ms in every workload. The cost model had assumed 40 ms (25 PUT/s); §Cost model now uses the measured rate.
- **Cold reads cost one GET.** C cold: 24.2 ms p50, 56.6 ms p99 for a 64 KiB ranged GET; 0.79 GETs per read, as on MinIO. §Added latency predicted 22.9 ms p50 with 20 ms GETs.
- **The caches hide S3 completely for reads.** C from memory: 10 µs p50; from the NVMe disk tier: 32 µs p50, 82 µs p99, faster than the laptop's 52 µs / 1.3 ms. The 55 ms p99.9 is the 0.2% of reads that still went to S3.
- **Throughput with writes is set by WAL latency, not by reads.** With 64 closed-loop clients, A runs at about 2 000 ops/s whatever the cache, since half the clients are always waiting for a ~55 ms write. More clients would raise it: one PUT carries any number of records (about 30 per PUT in A).
- **The group-commit interval matters much less on S3 than on MinIO.** On MinIO a 100 ms tick dominated write latency (103 ms vs 11 ms p50). On S3 the PUT itself is ~29 ms, so write p50 is 55–59 ms at every interval. The interval shows in the tail and in throughput: at 100 ms, writes that miss a chain wait for the tick (p99 155 ms vs 97 ms at 10 ms), throughput is about 25% lower, and the writer issues about a third fewer PUTs (23 vs 34 PUT/s).
- **Comparison with §Added latency.** That model (20 ms reads, 40 ms writes on top of MinIO) predicted A at 1 229 ops/s with a 94.7 ms write p50; S3 did 2 082 ops/s at 54 ms, because real PUTs were faster than the 40 ms assumed. Its read predictions held.

**Cost of the run.** The timed segments alone made about 20 000 PUTs and 290 000 ranged GETs; with loads and warm-ups, roughly 30 000 class-A and 350 000 class-B requests, about $0.30. Plus about 3 GB stored for an hour and about an hour of `m7gd.xlarge`; in-region transfer is free. Total under $1.

**To reproduce.** A bucket in us-east-1 and an instance with local NVMe in the same region (`m7gd.xlarge` here). Format and mount the NVMe, check out the repo onto it, then:
```sh
cargo build --release -p cirrus-bench --features s3
export AWS_ACCESS_KEY_ID=… AWS_SECRET_ACCESS_KEY=… CIRRUS_S3_REGION=us-east-1   # leave CIRRUS_S3_ENDPOINT unset
for w in a b c e; do for c in memory disk cold; do
  target/release/cirrus-bench --workload $w --cache $c --store s3:<bucket>
done; done
target/release/cirrus-bench --workload b --cache disk --store s3:<bucket> --ops 1000000 --warmup 50000 --group-commit-ms 10   # and 30, 100; also workload e, and b with --cache memory
```
`S3Config` takes static keys, so this needs an IAM user's access key rather than an instance role. On a new AWS account on the Free plan, `m7gd` instances are only offered after upgrading to the Paid plan. Delete the bucket's contents, the bucket, the instance and the IAM user afterwards.
