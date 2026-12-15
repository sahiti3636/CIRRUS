# Cirrus: an LSM tree whose only disk is S3

Cirrus is a key-value storage engine (an LSM tree) whose **only durable storage is an object store** (S3, or MinIO locally). It has no replicated log, no consensus protocol and no durable local disk. A single writer is fenced with S3's conditional writes. A stateless compactor and any number of read replicas coordinate through immutable objects in one bucket. Local disk is only a cache.

The engine is half the project. The other half is a **deterministic simulator** that runs the whole system in one thread, on a virtual clock, from a single seed. The simulated cluster has a writer, zombie writers, a compactor with garbage collection, replicas and clients. The simulator injects S3 errors, ambiguous PUTs, crashes, pauses, clock skew and disk-cache corruption, and checks every result against a reference model. **One million seeds pass**, and any failure replays exactly from its seed.

```
cargo sim --seeds 1000000          # 1M seeds, every fault type: 0 failures (6 min on a laptop)
cargo sim --seed 0x1c4f --trace    # replay one seed, event by event
```

## Why build on S3?

Per GB stored, object storage is roughly 14–20× cheaper than three EBS gp3 replicas provisioned at 50% fill, and it already does replication and durability for you. What you pay instead is request latency, 10–100 ms rather than 0.1 ms, plus a per-request price. Cirrus's design follows from those two facts:

- **Writes are batched** into one WAL object per group commit, and acknowledged only once that PUT succeeds.
- **Blocks are 64 KiB** and each SST's index and bloom filter come in one tail read, so a cold point read costs about one GET.
- **Compaction is size-tiered**, because every rewrite costs PUTs.
- **A tiered block cache** (memory, then local NVMe, then S3) makes hot reads local. A corrupt disk-cache entry is a miss, never an error.

[docs/benchmarks.md](docs/benchmarks.md) has the measured trade-off, including where S3 is *more* expensive than EBS. Small, write-heavy databases pay more in WAL PUTs than they save on storage. In the worked example (2 000 ops/s, 5% writes), Cirrus is cheaper above about 1 TB, and about 6× cheaper at 10 TB. That uses the WAL PUT rate measured on AWS S3.

## The hard parts

Everything durable is an immutable object, so caching is trivial. Coordination is not. With no leader election, these are the questions Cirrus has to answer (the proofs are in [docs/design.md](docs/design.md)):

1. **How does a new writer stop an old one that is merely paused?** Using WAL ids. WAL objects are created with `If-None-Match: *` at dense, sequential ids. A new writer creates an empty *fencing* object at the next id. The old writer's next PUT lands on an id it doesn't own and fails, and the old writer stops forever. Every write it acknowledged sits below the fence, so the new writer replays it. (§4.2, with the subtle case where an acknowledgement happens *after* the fence.)
2. **What does a PUT that timed out mean?** Possibly success. Every object carries a write token in its header. A retry that gets "precondition failed" reads the header back to tell "mine" from "theirs". (§4.1 I3.)
3. **How do you commit a manifest without a lock?** With compare-and-swap by create-only PUT of version `v+1`, plus idempotent edits whose "already applied" checks use monotone markers, never presence. (§6, §8.3; bug B-6 is why.)
4. **When can garbage collection delete anything?** Only by the *object store's* clock, never a process's. Retained manifests are protected, fencing objects are kept forever, and GC commits its own fencing manifest copy so that a slow commit can't resurrect a deleted SST. (§10; bugs B-11 to B-13.)

## What the simulator found

The bug log ([docs/bugs.md](docs/bugs.md)) is a project deliverable. It has 15 bugs in Cirrus itself, from design review, mutation testing, a live MinIO run and the simulator. Two the simulator found:

- **B-14, dirty reads.** A read on the writer could return a write whose WAL PUT later failed, so a value someone had *seen* could vanish. Fixed by reading at a durable snapshot.
- **B-15, a paused opener.** A writer paused between bumping the epoch and fencing the WAL could end up owning the WAL behind a newer writer's back. Fixed with an epoch re-check after the fence.

The checkers are tested too. Re-introducing six known protocol bugs one at a time, each one is caught, either by the random sweep or by a scripted scenario (design.md §11.9).

## Benchmarks (local MinIO, Apple M3 Pro)

YCSB, 100 000 records of 1 KB, 64 clients. Full tables, method and the cost model are in [docs/benchmarks.md](docs/benchmarks.md).

| Workload | Cache | Throughput | Read p50 / p99 | Write p50 / p99 |
|---|---|---|---|---|
| C (100% read) | memory | 457k ops/s | 14 µs / 139 µs | — |
| C | NVMe disk | 113k ops/s | 52 µs / 1.3 ms | — |
| C | none (every block from MinIO) | 12k ops/s | 4.6 ms / 18 ms | — |
| A (50/50) | memory | 44k ops/s | 6 µs / 126 µs | 1.5 ms / 5.5 ms |

The write latency depends on the group commit: under load, WAL PUTs chain back to back, so a write waits about one PUT. When the writer is idle, a write waits for the next tick (100 ms by default).

## Run it

You need Rust (the toolchain is pinned in `rust-toolchain.toml`; rustup installs it) and, for S3, the pinned MinIO.

```sh
# Tests, simulator, benchmarks: no S3 needed
cargo nextest run --workspace
cargo sim --seeds 10000
cargo ycsb --workload c --cache memory           # in-memory object store

# A real cluster on local MinIO
scripts/s3-test-server.sh                        # shell 1: pinned MinIO, throwaway data
export CIRRUS_S3_ENDPOINT=http://127.0.0.1:9000 \
       AWS_ACCESS_KEY_ID=minioadmin AWS_SECRET_ACCESS_KEY=minioadmin
cargo build --release -p cirrus-cli --features s3
B=target/release

# The writer: every command is acknowledged once its WAL object is in S3.
$B/cirrus-writer --store s3:cirrus-demo --create-bucket --root db/ \
    --exec "put hello world; put k2 v2; get hello"
# A second writer takes over (fences the first), replays the WAL and
# flushes it to an SST so that replicas can see it.
$B/cirrus-writer --store s3:cirrus-demo --root db/ --flush --exec "put k3 v3"
# Compaction + GC (run without --once to keep it going).
$B/cirrus-compactor --store s3:cirrus-demo --root db/ --once --gc
# A read replica.
$B/cirrus-reader --store s3:cirrus-demo --root db/ --scan
$B/cirrus-reader --store s3:cirrus-demo --root db/ --follow --poll-ms 1000

# YCSB against MinIO
cargo run --release -p cirrus-bench --features s3 -- --workload a --store minio --cache disk
```

Without S3, use `--store local:/some/dir` for any binary.

## Layout

| Crate | What |
|---|---|
| `cirrus-runtime` | Traits for every source of nondeterminism (clock, randomness, timers), the ranged-read trait and the disk-cache trait |
| `cirrus-format` | Byte formats: SST blocks, bloom filter, footer, WAL objects, manifest protobuf |
| `cirrus-storage` | The `ObjectStore` trait: S3, local filesystem and simulated stores, and a contract suite every store passes |
| `cirrus-core` | Memtable and iterators |
| `cirrus-cache` | Block cache: memory → checksummed disk → store |
| `cirrus-engine` | Writer (`Db`), WAL group commit and fencing, manifest CAS, compactor, replicas, GC |
| `cirrus-sim` | The deterministic simulator |
| `cirrus-bench` | YCSB driver and cost model |
| `cirrus-cli` | Binaries: `cirrus-writer`, `cirrus-reader`, `cirrus-compactor`, `cirrus-sim` |

The engine crates can't touch real time, threads, randomness or I/O. A root `clippy.toml` bans them, with narrow, documented exemptions. That's what makes the simulator possible.

More reading:
- [docs/architecture.md](docs/architecture.md): diagrams
- [docs/design.md](docs/design.md): every protocol and why it's safe
- [docs/format.md](docs/format.md): byte layouts
- [docs/bugs.md](docs/bugs.md): the bug log
- [docs/benchmarks.md](docs/benchmarks.md): benchmarks and cost model

## Status and limits

Done:
- the engine;
- the simulator (2M seeds: 1M on a laptop, 1M in CI);
- benchmarks against local MinIO and on AWS S3 (one run, us-east-1, 2026-12-15), with the store contract passing on both.

Not done yet:
- **Replica freshness.** Replicas read only flushed SSTs; tailing the WAL is a stretch goal.
- **Snapshots.** None yet, so compaction drops shadowed versions.
