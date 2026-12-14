# Benchmarks

YCSB-style benchmarks of Cirrus against a local MinIO, and a cost model for real S3 compared with an EBS-backed baseline (CLAUDE.md §7.9, M6). Each result lists the hardware, software and config it ran on, and the exact command that reproduces it.

**Read this first.** These runs use the pinned MinIO on the same laptop, so a request takes about 1 ms instead of S3's tens of milliseconds. Throughput and write latency are therefore much better than they would be on S3. Request *counts* do carry over, and the cost model uses only those. §Added latency repeats some runs with modelled S3 latency. A run on real AWS S3 is **Needs owner action** (§AWS run).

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

The same runs, but with `--latency-ms 20,40`: the counting wrapper sleeps 20 ms before every read request (GET, ranged GET, HEAD, LIST) and 40 ms before every PUT or DELETE, on top of MinIO's own time. This is a model of in-region S3, **not a measurement of it** (§AWS run). Latencies are in µs.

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
| S3 PUT latency for a WAL object | 40 ms | Typical in-region small-object PUT, not measured here; AWS's performance guide quotes 100–200 ms as a conservative figure. Lower latency means *more* chained PUTs |
| Load | 2 000 ops/s around the clock, B mix (5% writes, so 100 writes/s), 1 KB values | A moderate production load |
| Cache | disk mode, measured store-read rate (170 class-B per M ops) | The design point: hot data on local NVMe |
| Replica polling | 2 replicas, 1 LIST + 1 GET per second each | `ReplicaOptions` default poll interval |
| GC | 1 run per minute: probe PUT + HEAD, 3 LISTs | `cirrus-compactor --gc` default interval |

### WAL PUT rate

The group-commit loop flushes on every tick, then keeps flushing while writes are pending (docs/design.md §6.3). Rate of one writer, `cost::wal_puts_per_sec`:
- if writes arrive faster than one per PUT: `1 / put_latency`;
- otherwise: at most `1 / interval`.

At 100 writes/s and 40 ms PUTs, flushes chain: **25 PUT/s, $324 per month**. This one line dominates Cirrus's bill at small sizes, and it doesn't depend on data size. With 20 ms PUTs it doubles to $648; with 80 ms it halves to $162. Flushing only on the interval would cap it at 10 PUT/s, $130 per month, at the price of about 100 ms write latency.

### A month at 2 000 ops/s

| Item | Cirrus, 100 GB | Cirrus, 1 TB | Cirrus, 10 TB |
|---|---|---|---|
| WAL PUTs (25/s) | $324.00 | $324.00 | $324.00 |
| Block GETs (170 per M ops × 5 184 M ops) | $0.35 | $0.35 | $0.35 |
| Replica polls (2 × (LIST + GET) per second) | $28.00 | $28.00 | $28.00 |
| GC (per minute) | ≈ $1 | ≈ $1 | ≈ $1 |
| Flush and compaction PUTs | < $1 | < $1 | < $1 |
| S3 storage (1.5× × $0.023) | $3.45 | $34.50 | $345.00 |
| **Total** | **≈ $357** | **≈ $388** | **≈ $699** |

| Item | EBS, 100 GB | EBS, 1 TB | EBS, 10 TB |
|---|---|---|---|
| gp3 storage (3 × 2× data × $0.08) | $48.00 | $480.00 | $4 800.00 |
| Cross-AZ replication of writes (100 writes/s × 1.1 KB ≈ 285 GB/month × 2 followers × 2 sides × $0.01) | $11.40 | $11.40 | $11.40 |
| **Total** | **≈ $59** | **≈ $491** | **≈ $4 811** |

**Break-even:** S3 saves 3 × 2 × $0.08 − 1.5 × $0.023 = $0.4455 per GB-month, and Cirrus's fixed request cost is about $354 per month. So Cirrus is cheaper above about **790 GB** (`cost::breakeven_gb`), and at 10 TB it costs about 1/7 of the baseline. With interval-only flushing, the fixed cost drops to about $160 and break-even to about 360 GB.

**Cost per million operations** at 2 000 ops/s (5 184 M ops per month):

| | 100 GB | 1 TB | 10 TB |
|---|---|---|---|
| Cirrus | $0.069 | $0.075 | $0.135 |
| EBS baseline | $0.011 | $0.095 | $0.928 |

**Where this goes wrong:**
- **Cold reads are expensive.** Without the cache, the same load makes 416 713 GETs per million ops, about $864 per month for B. The disk tier makes them nearly free. Size it for the working set.
- **More writers mean more WAL cost.** The $324 is per active writer, that is, per database. Many small databases each pay it; that is why the interval-only mode matters for them.
- **More write throughput costs almost nothing extra** once flushes chain: the PUT rate is capped by PUT latency, and each PUT just carries more records.

## AWS run (Needs owner action)

No run on real S3 has been made. That needs an AWS account and money (REMAINING_WORK.md §1). Steps for the owner:
1. Create a bucket in us-east-1 (`aws s3 mb s3://<bucket> --region us-east-1`).
2. Start an instance in the same region with local NVMe, e.g. an `m7gd.xlarge` (4 vCPU, 237 GB NVMe). Mount the NVMe and use it as the `disk` cache directory: run from a checkout on that disk, or change `target/bench-cache`.
3. Install Rust, then `cargo build --release -p cirrus-bench --features s3`.
4. Export `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` (or an instance role, which needs a small change: `S3Config` takes static keys today) and `CIRRUS_S3_REGION=us-east-1`. Leave `CIRRUS_S3_ENDPOINT` unset.
5. Run the same matrix with `--store s3:<bucket>`, then delete the bucket's contents and the bucket.

**Expected cost:**
- Requests for the full 12-run matrix: about 15 000 PUT/LIST and about 300 000 GET, so under $0.20.
- Storage: about 3 GB for a few hours, under $0.01.
- Instance: about 2 hours of `m7gd.xlarge`, roughly $0.40–0.50 at on-demand prices (check the current price).
- In-region transfer: free.
- **Total under $1.**

What to compare: request counts per op should match the MinIO tables. Latencies will be higher, and §Added latency predicts them.
