# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

# Cirrus: an object-storage-native KV engine with deterministic simulation testing

> Working name: **Cirrus**. Rename freely; if you do, rename every `cirrus-*` crate consistently.

Read this file fully before making changes. If a request conflicts with a design decision here, flag the conflict instead of silently diverging.

---

## 0. Current state

**M1, M2 and M3a complete. Next: M3b (compactor), then M3c (read replicas), M3d (GC); see §9.** M3a open item: no real-filesystem `DiskStore` yet; where its I/O exemption goes is an owner decision (docs/design.md §7). M2d: `LocalFs` and `S3Store` both pass the shared contract suite. `S3Store` was verified against the **pinned MinIO `RELEASE.2025-10-15T17-29-55Z` (commit `9e49d5e7a648`)**, not yet against AWS S3. The observed MinIO behavior is recorded in docs/design.md §3.1 / §5.2, reproducible with `tools/s3-probe/`.
- **Exists:**
  - the workspace, toolchain pin, aliases and root `clippy.toml`;
  - `cirrus-runtime`: traits, plus `SeededRng`, `ManualClock`, and in-memory `ReadAt` for `Bytes`;
  - `cirrus-format`: internal key, block, bloom, footer, SST writer/reader, the **object header with mandatory `WriteToken`**, and the WAL object;
  - `cirrus-core`: memtable, iterators;
  - `cirrus-storage`: `ObjectStore`, `ObjectReader`, `SimObjectStore`, `LocalFs` (atomic create via hard link, per-key flock for If-Match), `S3Store` (feature `s3`, off by default so tokio and the AWS SDK stay out of the engine's graph), and the shared contract suite `contract` (feature `test-util`);
  - `cirrus-engine`:
    - `wal`: group commit, fencing, ambiguity resolution;
    - `manifest`: CAS commits with idempotent edits and rebase;
    - `Db`: open = epoch bump → WAL fence → replay; put/delete/get over the memtables and L0; `flush_memtable` = freeze → SST PUT → manifest CAS;
    - `gc::old_enough`: the age rule with its +1 s margin;
    - every SST read goes through a `BlockCache` (`DbOptions::block_cache`; default: private 64 MiB memory-only).
  - `cirrus-cache`: `BlockCache` (memory → disk → store, byte-bounded LRU tiers, single-flight misses, `CacheStats` counters), `CachedReader` (a caching `ReadAt`), the `DiskStore` trait, and `SimDisk` (torn writes, no-op fsync, ENOSPC, bit flips, read errors, crashes). Any disk failure is a miss, never an error (docs/design.md §7).
  - `cirrus-format` also has the manifest: header + `prost` protobuf, layout in docs/format.md §Manifest.
- **Test-only `block_on`:** `cirrus_runtime::block_on` and `cirrus_storage::contract` exist only under `cfg(test)` or the `test-util` feature. Enable that feature **only** from `[dev-dependencies]`.
- **Store contract:** docs/design.md §3 is the object-store contract. `cirrus_storage::contract` runs it; every new store adapter must pass `object_store_contract_tests!`.
- **Stubs:** `cirrus-sim`, `cirrus-bench` and `cirrus-cli` are stub crates, and `cirrus-engine` has a writer-side `Db` only: no read replicas, compactor or GC yet (M3b–d). Every binary (`cirrus-sim`, `cirrus-writer`, …, and `cargo ycsb`) prints "not implemented" and **exits 2**.
- **S3 contract run:**
  - Start the pinned server with `scripts/s3-test-server.sh` (throwaway data). Modes:
    - `--binary PATH` (verified): accepts an existing binary, e.g. Homebrew's, after checking that it reports the pinned commit. Auto mode uses it when it finds one.
    - `--source` (**not yet verified**): local Go build at the pinned commit. Never run: this machine has no Go.
    - `--docker` (**not yet verified**): Docker build, base images pinned by digest. Never run: the Docker daemon is off.
  - The 18 live contract cases are `#[ignore]`d. A normal run shows them as **skipped**. Run them with the exact command in §8; without the endpoint they **fail** rather than pass. The mocked-HTTP adapter tests (409 etc.) always run with `--features s3`.
  - Don't use upstream MinIO downloads or images: the binaries return 410, and the `minio/minio` images on Docker Hub and quay.io are gone.
- **Commands:** `cargo sim …` does not work until M4, so the last two steps of §7.8 can't pass yet. Everything else in §7.8 and §8 works.

Update this section whenever a milestone (§9) lands. Don't assume a command in this file works until this section says that milestone is done.

---

## 1. What we are building

A **key-value storage engine (LSM tree) whose only durable storage is an object store (S3 / MinIO)**.
There is no local durable disk: local disk is only a cache. The whole system is built so it can be run inside a **deterministic simulator**, which makes every failure reproducible from one seed (FoundationDB / TigerBeetle style).

Two goals, of equal weight:

1. **Engine**: a correct, fast, cheap LSM engine on object storage
   - a single active writer, fenced with object-store conditional writes (no ZooKeeper, no Raft)
   - any number of read replicas
   - a stateless compactor that runs as its own process
   - a tiered cache (memory → local NVMe → S3)
2. **Correctness**: a deterministic simulation harness that runs millions of fault-injected scenarios
   - injected faults: S3 errors and latency, ambiguous PUT results, process crashes, cache-disk corruption, clock skew
   - results checked against a reference model

Inspiration (for design reading, not code copying): SlateDB, WarpStream, turbopuffer, Neon, FoundationDB simulation, TigerBeetle VOPR.

### Non-goals (do not build unless explicitly asked)
- SQL, query planning, secondary indexes
- Raft or any consensus protocol. The object store provides durability and replication, and conditional writes provide coordination.
- Multiple concurrent writers on one database
- Transactions across keys. (A stretch goal may add a batched atomic `WriteBatch`; that's allowed.)
- Supporting object stores without conditional writes

---

## 2. Tech stack and toolchain

- **Rust, edition 2024 → requires Rust ≥ 1.85.** Pin the toolchain in `rust-toolchain.toml` at the repo root:
  ```toml
  [toolchain]
  channel = "1.85.0"          # minimum; bump deliberately in its own commit
  components = ["rustfmt", "clippy"]
  ```
- Cargo workspace; every package name is prefixed with `cirrus-` (§3)
- Async runtime: `tokio` **only in production adapters and binaries**. Core crates are runtime-agnostic (see §5).
- Object store client: the `object_store` crate (or `aws-sdk-s3`), wrapped behind our own `ObjectStore` trait
- Serialization of the manifest: `prost` (protobuf) with explicit format versioning
- Checksums: `crc32c`
- Testing: `cargo nextest`, `proptest`, our own simulator
- Benchmarks: a YCSB-style workload generator in `cirrus-bench`
- Local S3: the pinned MinIO from `scripts/s3-test-server.sh` (docs/design.md §3.1). It must support conditional PUT (`If-None-Match: *`, `If-Match: <etag>`); check the version before relying on it. Use the in-memory `SimObjectStore` for unit and simulation tests.

---

## 3. Workspace layout

Package names are **always prefixed** (`cirrus-*`). A bare `core` package would clash with Rust's built-in `core` library: paths like `core::fmt` become ambiguous, and some macros break. Directory names may stay short.

| Directory | Package | Purpose |
|---|---|---|
| `crates/runtime/` | `cirrus-runtime` | Traits for every nondeterministic source (`Clock`, `Rng`, `Spawner`, `Sleep`) plus the I/O-free `ReadAt` range-reader trait. No real-I/O impls. |
| `crates/format/` | `cirrus-format` | Byte formats: internal keys, SST (blocks, index, bloom, footer), WAL objects, manifest protobuf. Reads via `ReadAt`; **no I/O, no `ObjectStore`**. |
| `crates/storage/` | `cirrus-storage` | `ObjectStore` trait + impls: S3 (prod), LocalFs (dev), SimObjectStore (simulation, fault injection). Implements `ReadAt` for object byte ranges. |
| `crates/core/` | `cirrus-core` | Memtable, iterators (`KvIterator`, `MergingIterator`, snapshot `VisibleIter`). Block builder/reader and bloom filter live in `cirrus-format`, since they are part of the SST byte format and its proptests |
| `crates/cache/` | `cirrus-cache` | Block cache (memory, S3-FIFO or LRU) + disk cache (local NVMe, checksummed) |
| `crates/engine/` | `cirrus-engine` | `Db`: writer, reader replica, manifest manager, flush, compactor, GC, recovery |
| `crates/sim/` | `cirrus-sim` | Deterministic simulator: executor, fault injectors, workloads, reference model, checkers |
| `crates/bench/` | `cirrus-bench` | YCSB-style benchmarks, cost model |
| `crates/cli/` | `cirrus-cli` | Binaries: `cirrus-writer`, `cirrus-reader`, `cirrus-compactor`, `cirrus-sim` |

```
docs/
  design.md      # Architecture + protocols (keep in sync with code)
  format.md      # Byte-level formats with versions
  bugs.md        # Bug log of issues found by the simulator (see §7.5)
  benchmarks.md  # Benchmark methodology and results
tests/
  regression_seeds.txt   # Seeds that once failed; run in CI forever
.cargo/config.toml       # cargo aliases (§8)
clippy.toml              # determinism lint, default-deny (§5)
rust-toolchain.toml
```

### Dependency graph (A → B means "A depends on B")
```
cirrus-format  → cirrus-runtime
cirrus-storage → cirrus-runtime
cirrus-core    → cirrus-format, cirrus-runtime
cirrus-cache   → cirrus-core, cirrus-runtime
cirrus-engine  → cirrus-cache, cirrus-core, cirrus-format, cirrus-storage, cirrus-runtime
cirrus-sim     → cirrus-engine (+ everything below it)
cirrus-bench   → cirrus-engine (+ everything below it)
cirrus-cli     → cirrus-engine, cirrus-sim, cirrus-bench
```
- `cirrus-format` must not depend on `cirrus-storage`. SST and WAL readers take a `ReadAt` (ranged reads) from `cirrus-runtime`, and `cirrus-storage` implements it. This keeps format proptests pure in-memory.
- `cirrus-engine` must **never** depend on `tokio`, `std::time`, or a real network or filesystem directly.

---

## 4. Architecture and protocols

### 4.1 Bucket layout
```
{db_root}/
  wal/{wal_id:020}.wal          # immutable WAL objects; ids strictly sequential
  sst/{sst_id}.sst              # immutable SSTs; sst_id = ULID-like id derived from the injected Rng and Clock
  manifest/{version:020}.pb     # immutable manifest versions; the highest version is current
  gc/clock-probe                # tiny object GC overwrites to read the store's own clock (§4.9)
```
Except for `gc/clock-probe`, every object is **immutable once written**. Nothing is overwritten in place. This is why caching is trivial and why the conditional-write protocol works.

### 4.2 Internal key and ordering
`InternalKey = user_key ‖ seq (u64, big-endian, inverted for descending) ‖ kind (u8: Put=1, Delete=0)`.
Order by user_key ascending, then seq descending. A Delete is a tombstone. Tombstones are dropped only in a compaction that includes the bottom-most sorted run.

### 4.3 Write path and group commit
1. `put` / `delete` append to an in-memory WAL buffer and insert into the active memtable.
2. The WAL buffer is flushed as one object, `wal/{next_wal_id}.wal`, when **either** `wal_flush_interval` (default 100 ms) **or** `wal_flush_bytes` (default 4 MiB) is reached.
3. A write is **acknowledged only after its WAL object's PUT succeeds**, unless the caller uses `WriteOptions { await_durable: false }`.
4. When the memtable exceeds `memtable_bytes` (default 64 MiB), it is frozen and flushed to an L0 SST. Then a new manifest version is committed that records the SST and advances `replay_after_wal_id`.

### 4.4 Writer fencing (critical — do not simplify)
WAL objects are written with **`If-None-Match: *`**, which makes them create-only. Because WAL ids are strictly sequential, this works as a fence:

- On startup, a new writer reads the latest manifest. It lists `wal/` to find the max id `n`, then writes an **empty fencing WAL object at `n+1`** with `If-None-Match: *`.
  - If that write fails because the object already exists, the old writer wrote `n+1` first. The new writer lists again and retries at the new max + 1.
- The old writer's next WAL PUT, to an id the new writer already took, fails with a precondition error. **The old writer must then stop permanently** (`Error::Fenced`). It must never skip ahead to a later id.
- The fence id is `max(listed max, manifest.replay_after_wal_id) + 1`. GC may have deleted every WAL id up to `replay_after_wal_id`, and listing alone would then reuse ids that replay skips.
- Why this is safe: every write the old writer acknowledged lives in a WAL object with an id ≤ the new writer's fence, so the new writer replays it.
- The manifest is also committed by CAS. Version `v+1` is written with `If-None-Match: *`. Losing that race means re-reading, merging and retrying. The manifest records `writer_epoch` and `compactor_epoch`, and a process whose epoch is stale must stop.

**Ambiguous PUT results**: a PUT can time out after it actually succeeded. All retry logic must treat "precondition failed on retry of my own write" as *possibly my own success*. Resolve it by reading the object back and comparing a write-token or UUID embedded in the object header. This case is a main target for the simulator.

### 4.5 Manifest
The manifest is a protobuf containing:
- `format_version`, `version`
- `writer_epoch`, `compactor_epoch`
- `replay_after_wal_id`
- `l0: [SstInfo]`, newest first
- `sorted_runs: [SortedRun { id, ssts: [SstInfo] }]`
- `next_seq`
- `flushed_seq`: every seq ≤ it is in an SST. Only writer flushes advance it, and it only grows. It is the marker for "this flush already applied" (docs/design.md §6). Edits must test monotone markers, never presence.
- an optional `checkpoints` field, reserved for later stretch goals

The schema lives in `crates/format/proto/manifest.proto` and is frozen by golden fixtures (docs/format.md §Manifest).

`SstInfo` holds `id, first_key, last_key, size, min_seq, max_seq, num_entries`.

### 4.6 SST format (see docs/format.md for byte layout)
- Data blocks have a default size of **64 KiB** (bigger than local-disk engines, to keep the number of S3 GETs low). They use prefix compression with restart points every 16 keys, and each block has a crc32c checksum.
- The index block maps each block's last key → (offset, len).
- There is one bloom filter per SST, with a default of 10 bits per key.
- The footer holds index and filter handles, the format version, a magic number and a checksum. Readers fetch the footer, index and filter with **one ranged read of the tail of the object** through `ReadAt`. It is a speculative suffix read of `tail_read_bytes` (default 256 KiB), and costs one extra read only when the index + filter are bigger than that (docs/format.md §SST).

### 4.7 Read path
1. Look in the memtable, then the frozen memtables.
2. Then L0 SSTs (newest first), then sorted runs. Within a run, binary-search by key range.
3. Skip an SST when its bloom filter says the key is absent.
4. Block fetches go through `cirrus-cache` (memory → disk → ranged GET).

**Read replicas** poll the manifest every `manifest_poll_interval`. They read only SSTs and do not tail the WAL in the MVP. Tailing the WAL for freshness is a stretch goal.

### 4.8 Compaction
- The compactor is a separate process with its own `compactor_epoch`.
- The strategy is **size-tiered sorted runs**, because it rewrites data fewer times than leveled compaction and every rewrite costs S3 PUTs.
- The compactor writes new SSTs, then commits the manifest via CAS. If the writer committed in between, it re-reads, rebases and retries. It must never drop an SST the writer added concurrently.

### 4.9 Garbage collection
An object can be deleted only if **all** of these hold:
- No manifest within `gc_manifest_retention` references it. Retention counts manifest **versions**, not time.
- It is older than `gc_grace_period + 1 s` (default grace 10 min) **according to the object store's clock**. The extra second covers `LastModified`'s whole-second resolution (proof in `docs/design.md` §5.1). This protects readers that are still on older manifests.
- For WAL objects: its id ≤ `replay_after_wal_id`.

GC never deletes the latest manifest or **any** fencing WAL object. Not just the latest: a zombie several takeovers behind still targets an older writer's fence id, and deleting it would let the zombie's create-only PUT succeed (`docs/design.md` §4.2). A fencing object is a WAL object of exactly 57 bytes.

**Which clock decides "older" (design decision; record it in `docs/design.md`):** the GC process's own clock is **never** used. The simulator injects clock skew between processes (§6.3), and a GC whose clock runs fast would delete objects a lagging reader still needs. So:
1. On each run, GC overwrites `gc/clock-probe` and HEADs it. The probe's `LastModified` is `store_now`, the time as the object store sees it.
2. To compute an object's age, use `store_now − object.LastModified`, the object's own server timestamp from LIST/HEAD. Delete only if the age is **strictly greater than** `gc_grace_period + 1 s`.
3. Both timestamps come from one clock, the store's, so skew between processes doesn't matter. Our processes' clocks are used only for timeouts and pacing, never for safety decisions.

The simulated object store keeps a single store clock that is independent of every process clock. The simulator also checks that GC never deletes an object referenced by a manifest any live reader holds, regardless of the skew injected.

*Alternative not chosen:* putting a commit timestamp in each manifest. That still depends on the writer's clock and doesn't cover objects (like orphaned SSTs) that no manifest references. If you decide to switch, update this section and `docs/design.md`.

### 4.10 Cache
- The memory block cache uses S3-FIFO (LRU is acceptable for the MVP), keyed by `(sst_id, block_offset)`.
- The disk cache stores blocks with their checksums, and **every read from it verifies the checksum**. On a mismatch, drop the entry and re-fetch from the object store. Disk-cache corruption must never surface to a user.

---

## 5. Determinism rules (enforced, non-negotiable)

Every source of nondeterminism goes through `cirrus-runtime` traits that are passed in from outside.

**Forbidden in deterministic code:**
- `std::time::{Instant, SystemTime}::now`, `tokio::time::*` → use `Clock`
- `rand::thread_rng`, `rand::random`, `uuid::Uuid::new_v4` → use `Rng`
- `tokio::spawn`, `std::thread::spawn` → use `Spawner`
- `std::collections::HashMap` / `HashSet` with the default hasher **where iteration order affects behavior** → use `BTreeMap`, or a seeded hasher from `Rng`
- Direct filesystem or network calls → use `ObjectStore`, `ReadAt`, or the disk-cache trait

### How the lint is scoped
Clippy looks for `clippy.toml` starting in each crate's directory and walking up through its parents. That means one file at the workspace root applies to **every** crate. We use that as the default:

1. **A root `clippy.toml` bans the items above** with `disallowed-methods` / `disallowed-types`. By default, every crate is restricted.
2. **Exemptions are explicit and narrow**, with `#![allow(clippy::disallowed_methods, clippy::disallowed_types)]`:

| Code | Restricted? | Exemption scope |
|---|---|---|
| `cirrus-runtime`, `cirrus-format`, `cirrus-core`, `cirrus-cache`, `cirrus-engine` | **Yes, fully** | none |
| `cirrus-storage` | Yes, except real-I/O adapters | module-level allow in `s3.rs` and `local_fs.rs` only; `sim_store.rs` stays restricted |
| `cirrus-sim` | Yes, except the multi-process seed-sweep driver | module-level allow in `sweep.rs` only; the executor, faults, model and checkers stay restricted |
| `cirrus-bench`, `cirrus-cli` | No | crate-level allow in `lib.rs` / each `main.rs` |

Don't add new allows without a comment explaining why, and never allow these lints inside a restricted crate's core modules.

### Other rules
- Do not branch on wall-clock time. Use the timeouts the injected `Clock` provides.
- Logging must not change behavior. A simulation run with logging on and one with logging off must give identical results.
- Any new dependency used in a restricted crate must be checked for hidden threads, timers or randomness.

**Determinism self-check**: `cargo sim --seed S --check-determinism` runs a seed twice and asserts that the event traces match byte for byte. CI runs this on a sample of seeds.

---

## 6. Simulator (`cirrus-sim`)

### 6.1 Executor
A single-threaded, cooperative async executor with a **virtual clock**. Time advances only when every task is blocked; it then jumps straight to the next timer. All tasks are scheduled in the order given by the seeded `Rng`.

### 6.2 Simulated processes
One simulation runs these processes together:
- 1 writer, plus possibly a second "zombie" writer started to test fencing
- 1 compactor
- N read replicas
- K client tasks

Any process can be **crashed** at any await point. A crash drops its in-memory state; only the simulated object store and its disk cache survive. A crashed process can be restarted.

Each process has its own skewed `Clock`. The simulated object store has its own separate store clock, which sets `LastModified` (§4.9).

### 6.3 Fault injection
Each seed randomly picks fault probabilities ("swarm testing"):
- **Object store**:
  - latency drawn from a heavy-tailed distribution
  - 503/throttling errors
  - timeouts **after a successful PUT** (ambiguous success)
  - **409 `Conflict` on conflicting conditional writes** (not applied, retry), at a meaningful rate when two writers race on one key: AWS S3 returns it, but the pinned MinIO never does (docs/design.md §3.1, Q3). So the simulator is the only place the engine's handling of it is exercised end to end. The adapter's own translation is unit-tested with a mocked HTTP response.
  - slow LISTs
  - (S3 itself is strongly consistent. Do not inject stale reads unless running in an explicit "weak store" mode.)
- **Disk cache**: torn writes, bit flips, fsync that silently does nothing, ENOSPC
- **Process**: crash/restart, pauses (to simulate a GC pause in a zombie writer), clock skew between processes and relative to the store clock

### 6.4 Workload and oracle
- Clients issue random `put`, `delete`, `get` and `scan` calls over a small key space, chosen to cause plenty of conflicts.
- A **reference model** (a `BTreeMap`) is updated **only for acknowledged writes**. Writes that were in flight when a crash happened are "maybe" writes: a later read may see either outcome, but once one outcome is observed, it must stay consistent.
- Checkers:
  - **No lost acknowledged writes**: after recovery, every acked write, or a later write to the same key, is visible.
  - **No phantom writes**: no value appears that was never written.
  - **Read-your-writes** on the writer; replicas may lag but **never go back in time** (monotonic manifest version per replica).
  - **Fencing**: no two writers ever both succeed in committing at the same epoch.
  - **Structure**: SSTs in a sorted run don't overlap, manifests are valid, and GC never deletes anything still referenced, including by a manifest a live reader holds, under any clock skew.
  - **Scan correctness**: results are sorted, have no duplicates, and match the model's snapshot.

### 6.5 Running
Use the `cargo sim` alias (§8), which expands to `cargo run --release -p cirrus-cli --bin cirrus-sim --`:
```
cargo sim --seed 0xDEADBEEF                  # one seed, full trace on failure
cargo sim --seeds 1000000 --jobs 16          # sweep (parallel *processes*; each sim is single-threaded)
cargo sim --seed 0x... --check-determinism
cargo sim --regression                       # run tests/regression_seeds.txt
```
When a seed fails, the simulator prints the seed, the fault config and a compact event trace, and it can shrink the failing workload.

---

## 7. How to work in this repo (instructions for Claude Code)

1. **Protocol changes go into docs first.** Any change to fencing, manifest CAS, recovery, compaction commit or GC (including the clock rule in §4.9) → update `docs/design.md` in the same change, and explain why it is safe.
2. **Format changes** → bump `format_version`, update `docs/format.md`, and add round-trip proptests.
3. **Never "fix" a simulator failure by weakening a checker**, lowering fault rates, or special-casing a seed. Find the root cause. If a checker is genuinely wrong, explain why in the commit message and in `docs/bugs.md`.
4. **Every simulator failure you fix gets its seed appended** to `tests/regression_seeds.txt`.
5. **Bug log** (`docs/bugs.md`). Each entry contains:
   - seed and fault config
   - symptom
   - root cause
   - fix (commit)
   - which invariant caught it

   This log is a key project deliverable, so keep it honest and detailed.
6. Library code has no `unwrap()` / `panic!`. Use `expect("invariant: …")` only for true invariants. Errors use `thiserror` in libraries and `anyhow` in binaries.
7. Keep changes small and reviewable. Prefer one concept per commit.
8. Before saying any task is done, run the full check (all of these must pass):
   ```
   cargo fmt --check
   cargo clippy --workspace --all-targets -- -D warnings
   cargo nextest run --workspace
   cargo sim --regression
   cargo sim --seeds 10000
   ```
   Without the alias, `cargo sim …` is `cargo run --release -p cirrus-cli --bin cirrus-sim -- …`.

   **The two `cargo sim` steps are required only once §0 says M4 is done.** Until then the `cirrus-sim` stub exits 2 by design. Run the first three steps, and in the report say that the simulator steps were skipped because M4 hasn't landed. Never make the stub exit 0, and never call a skipped step a pass.
9. Performance work must come with a benchmark result in `docs/benchmarks.md`: before and after numbers, plus the hardware and config used.
10. When a milestone lands, update §0 (current state) and tick it off in §9.

---

## 8. Common commands

Cargo aliases live in `.cargo/config.toml` (create it in M1):
```toml
[alias]
sim  = "run --release -p cirrus-cli --bin cirrus-sim --"
ycsb = "run --release -p cirrus-bench --"
```
(Don't name an alias `bench`, `test`, `run`, etc.: Cargo ignores aliases that shadow built-in commands.)

```
scripts/s3-test-server.sh                                    # local S3: pinned MinIO, throwaway data (§0)

cargo build --workspace
cargo nextest run --workspace                                # all tests
cargo nextest run -p cirrus-format sst::roundtrip            # one test by filter
PROPTEST_CASES=10000 cargo nextest run -p cirrus-format      # deeper proptest run
cargo clippy --workspace --all-targets -- -D warnings

# S3 adapter against live MinIO (the 18 contract cases are #[ignore]d; see §0)
scripts/s3-test-server.sh                                    # shell 1: pinned MinIO, throwaway data
CIRRUS_TEST_S3_ENDPOINT=http://127.0.0.1:9000 \
  cargo nextest run -p cirrus-storage --features s3 --run-ignored only   # shell 2: exactly 18 run
cargo nextest run -p cirrus-storage --features s3            # without MinIO: mocks run, 18 show as skipped

cargo sim --seed 0xDEADBEEF                                  # simulator (see §6.5)
cargo ycsb --workload a --records 10000000 --store minio   # benchmarks
```

---

## 9. Milestones (check off as completed; also update §0)

- [x] **M1 (wk 1–2)**:
  - workspace with `cirrus-*` crates, `rust-toolchain.toml`, `.cargo/config.toml`, root `clippy.toml` + exemptions (§5)
  - `cirrus-runtime` traits including `ReadAt`
  - `cirrus-format` (internal key, block, SST, footer) with proptests
  - memtable; SST writer/reader on an in-memory `ReadAt`
- [x] **M2 (wk 3–4)**:
  - `ObjectStore` trait + S3/LocalFs/Sim impls (implementing `ReadAt`)
  - WAL objects + group commit; manifest CAS
  - **writer fencing protocol (§4.4)**; crash recovery
- [ ] **M3 (wk 5–6)**, in this order:
  - [x] **M3a: block cache + checksummed disk cache** (§4.10). Done, except the real-filesystem `DiskStore` (exemption decision pending, docs/design.md §7). Tests: corruption (bit flip, torn write, silently failed fsync) → the entry is dropped and the block re-fetched from the store; corruption never reaches a reader.
  - [ ] **M3b: compactor process**:
    - size-tiered sorted runs, CAS rebase, and `compactor_epoch` fencing;
    - its "already applied" check uses a monotone `last_compaction_id` (docs/design.md §6);
    - scripted interleaving tests against concurrent writer flushes, including the ambiguous-flush → compaction → flush-retry case (`flush_retry_after_compaction_moved_the_sst_does_nothing`) and its mirror, `compactor_retry_after_writer_flush_does_nothing`.
  - [ ] **M3c: read replicas** polling the manifest (§4.7). Test: a replica's manifest version never goes backwards.
  - [ ] **M3d: GC using the store clock** (§4.9). Last, because it's the most dangerous. Tests:
    - never delete anything a retained manifest references;
    - keep anything a reader on an older manifest needs within the grace period;
    - the +1 s rounding margin;
    - orphan SSTs from a crash before commit get collected (`gc_deletes_orphan_sst_from_crashed_flush_after_grace`);
    - never delete the latest manifest or any fencing WAL object.

    Then run `cargo-mutants` on the GC module specifically.
- [ ] **M4 (wk 7–8)**:
  - simulator executor + virtual clock, with per-process clocks and a separate store clock
  - fault injectors
  - reference model + checkers
  - determinism self-check
- [ ] **M5 (wk 9)**:
  - large seed sweeps; fix bugs
  - fill in `docs/bugs.md`
  - regression seeds in CI
- [ ] **M6 (wk 10)**:
  - YCSB benchmarks: p50/p99 latency vs. cache hit rate, throughput, and **cost per million ops** vs. an EBS-backed baseline
  - write-up in `docs/benchmarks.md` + architecture diagram

### Stretch goals (only after M6)
- Readers tail the WAL for fresher reads
- Zero-copy **branching/checkpoints** that pin a manifest version, with GC that is aware of them
- Batched atomic `WriteBatch`
- Compression per block (LZ4/Zstd), with the cost and latency impact measured
- An `io_uring` disk cache backend on Linux

---

## 10. Definition of "impressive enough"
The project is done when it has:
- a reproducible benchmark table with p50/p99 latency and cost per million ops
- ≥ 1M simulated seeds passing with all fault types enabled
- a bug log with real, non-trivial bugs the simulator caught
- design docs that explain *why* each protocol is safe

All of this should stand up to a 45-minute deep-dive interview.