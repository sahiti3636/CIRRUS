# Phase 1 — M3a: finish the disk cache (`LocalDisk`)

## Summary

M3a is complete.
- The `DiskStore` trait now lives in `cirrus-runtime`, next to `ReadAt`.
- `LocalDisk`, the real-filesystem `DiskStore`, is in `cirrus-storage/src/local_disk.rs`. That file is the only new lint exemption, and it is listed in CLAUDE.md §5. `cirrus-cache` stays fully restricted.
- `SimDisk` and `LocalDisk` share one contract suite.
- New tests in the exempt module cover:
  - restart, the byte limit, and crash leftovers;
  - concurrency with real threads.
- B-8 now has a real-thread regression test. That test fails 3 runs out of 3 when the bug is put back.
- Re-reading the old code showed the B-8 entry in `docs/bugs.md` was wrong, and it has been corrected. The old code never fetched a block twice. Its only defect was a check that no deterministic test could reach.
- An intact cache entry from another format version is now tested to be a miss, never an error, and the behaviour is documented.

## Done

| Requirement | How it's met | Tests |
|---|---|---|
| Move `DiskStore` to `cirrus-runtime`; update `cirrus-cache` and `SimDisk` | `crates/runtime/src/disk.rs` holds `DiskStore` and `DiskError`, which `cirrus-runtime` re-exports. `crates/cache/src/disk.rs` is deleted. The cache, `SimDisk` and the engine tests import the trait from `cirrus_runtime`. The trait docs state the name rule: 1–255 bytes of `[A-Za-z0-9._-]`, no leading `.` | all existing cache and engine tests |
| `LocalDisk` in `cirrus-storage/src/local_disk.rs`, added to the CLAUDE.md §5 table; no exemption in `cirrus-cache` | A module-level `#![allow]` with a comment, in that file only. The §5 table row now lists `s3.rs`, `local_fs.rs` and `local_disk.rs` | workspace clippy `-D warnings` |
| One shared contract suite for both; fault tests stay sim-only | `cirrus_runtime::disk_store_contract_tests!` (feature `test-util`), 8 cases | `sim_disk::tests::contract::*`, `local_disk::tests::contract::*` (8 + 8) |
| Atomic entries: temp file, fsync, rename, fsync the directory | `do_write` opens `tmp/{seq:016x}.tmp` with `create_new`, then `write_all`, `sync_all`, rename into `entries/`, and fsyncs `entries/`. The temp file is removed on any error | `writes_leave_nothing_in_tmp`, `concurrent_readers_writers_and_removers_never_see_partial_files`, `fsync_dir_reports_a_missing_directory` |
| Reopen rebuilds the LRU index | `BlockCache::with_disk` lists the directory (existing code) | `with_block_cache::a_restarted_cache_serves_its_entries_from_disk` (4 disk hits, 0 store fetches after the restart) |
| Reopen enforces the byte limit, including a lower one | Existing eviction on open, now checked against real files | `with_block_cache::reopening_with_a_lower_limit_deletes_down_to_it` (3 files left, bytes on disk ≤ limit, survivors served from disk) |
| Reopen deletes leftover temp files | `open` empties `tmp/` while holding the directory lock | `open_deletes_leftover_temp_files_and_keeps_entries`, `with_block_cache::a_restart_after_a_crash_mid_write_ignores_the_half_written_file` |
| Real-thread concurrent readers/writers test | 8 threads run 300 operations each (write, read, remove) on 3 names. Each read is either NotFound or a whole file from a single writer | `concurrent_readers_writers_and_removers_never_see_partial_files`, `list_racing_removes_never_fails` |
| Versioned entries: a version mismatch is a miss, never an error; update format.md | `decode` already rejected other versions after the crc check. That path is now tested, and format.md §Disk cache entry gained a "Versioning" paragraph | `entry::tests::other_versions_are_rejected_even_with_a_valid_crc`, `block_cache::an_entry_of_another_version_is_a_miss_and_is_rewritten` |
| B-8 regression: force the race deterministically and assert exactly one store read, or document why it can't be forced | It can't be forced deterministically: the window has no `.await` inside it. It **can** be forced with real threads, so the test uses them. CLAUDE.md §6.1 says to cover such races with real-thread tests, not simulator scenarios, so Phase 5 needs no scenario for B-8 | `with_block_cache::b8_concurrent_misses_on_one_block_cost_one_fetch_memory_only` and `..._with_local_disk` |
| Mark M3a done in §9 | §9 is ticked, and §0, §3 and §5 are updated | n/a |

Other hardening:
- Only one `LocalDisk` can own a directory at a time: a non-blocking flock on `LOCK`, tested by `a_directory_has_one_owner_at_a_time`.
- Names that aren't plain files are rejected: `names_that_are_not_plain_files_are_rejected`.
- I/O errors map onto `DiskError` (NotFound / NoSpace / Io): `io_errors_map_onto_disk_errors`.

## Design decisions

1. **The `DiskStore` trait lives in `cirrus-runtime`.** `cirrus-storage` can implement it without depending on `cirrus-cache`, and `cirrus-cache` stays fully restricted. The normal dependency graph in CLAUDE.md §3 is unchanged. `cirrus-storage` gains `cirrus-cache` as a **dev-dependency only**, so its exempt tests can run `BlockCache` over a real disk.
2. **One owner per directory (flock).** `open` deletes everything in `tmp/`. That is only safe if no other process is writing there, so a second `open` of the same directory fails with `WouldBlock`.
3. **Temp names are `tmp/{seq:016x}.tmp`.** They used to be `{name}.{pid}.{seq}`. A test caught that a 255-byte entry name plus that suffix exceeds the OS file-name limit (`ENAMETOOLONG`). The lock makes the pid unnecessary.
4. **`list` skips entries it can't stat.** Most often the entry was removed mid-listing. Failing the whole `list` would start the cache's disk tier empty, while skipping loses at most that one entry. This change came from mutation testing (see below).
5. **ENOSPC is detected via `ErrorKind::StorageFull` only.** On Rust ≥ 1.83, raw errno 28 already maps to it, so the separate raw-code check was redundant. Mutation testing showed it was never independently exercised.
6. **Blocking I/O inside the futures**, as `LocalFs` already does. That is fine for the current single-threaded executors. A tokio production path would want an offloading wrapper or `io_uring`. This is deferred to M6 and recorded in design.md §7.
7. **B-8 coverage lives in `cirrus-storage`,** because only an exempt module may spawn real threads (CLAUDE.md §5). The test drives `BlockCache` directly, with a memory-only cache and with one over `LocalDisk`.

## Bugs found

- **B-8 corrected (docs/bugs.md).** The entry claimed the pre-fix code could fetch a block twice. That was wrong: the old leader's memory re-check prevented it. The defect was that this one guarding line was reachable only through a multi-threaded race, so no deterministic test exercised it. The entry also now records:
  - why no single-threaded scheduler, including the M4 simulator, can reach the window;
  - the new real-thread regression test, and how it was checked.
- **No new B-number.** The `ENAMETOOLONG` temp-name problem was caught by a test on the same day the code was written, before the code ever ran anywhere else. I didn't log it as a separate bug.

**How the B-8 test was checked.** I put the gap back temporarily: the memory check moved back outside the flights lock, with no re-check.
- Results: `..._memory_only` failed 3 out of 3 runs, with 2, 4 and 5 duplicate fetches.
- Why `..._with_local_disk` cannot catch this ordering: the leader fsyncs its disk entry between filling memory and removing its flight, so a late thread always finds the flight and joins it. That variant still asserts zero disk hits (no second leader) and serves as a real-disk concurrency test.
- The original `block_cache.rs` was restored and verified with `cmp`.

## Mutation testing

The run was `cargo mutants -j 1 -p cirrus-storage -f crates/storage/src/local_disk.rs`.

**First run:** 61 mutants, 22 caught, 30 unviable, **9 missed**:

| Missed mutant | Resolution |
|---|---|
| `io_err`: `\|\|` → `&&` | The raw-errno check was redundant (decision 5). Removed it; the test now builds the error both ways |
| `fsync_dir` → `Ok(())` | Its durability effect is only observable across a power cut. `fsync_dir_reports_a_missing_directory` pins that it really opens and syncs |
| `open`: 3 mutants of the `NotFound` guard in temp cleanup | That branch was unreachable: we hold the lock, so nothing else removes files from `tmp/`. Removed the branch |
| `do_list`: 3 mutants of the metadata `NotFound` guard | Changed the behaviour to skip any entry that can't be stat'ed (decision 4). Added `list_racing_removes_never_fails` |
| `do_remove`: guard → `true` | Added `removing_something_that_is_not_a_file_is_an_error` |

**Second run:** `53 mutants tested in 6m: 23 caught, 30 unviable`, with **0 missed and 0 timeouts**.

**Not run separately on the other changed files:**
- The `cirrus-cache` changes in this phase are import paths plus new tests. M3a's earlier mutation rounds over `cirrus-cache` already reached 0 missed.
- `runtime/src/disk.rs` is a trait and an error enum.
- `disk_contract.rs` is test code.

## Full check

All commands ran with `CARGO_BUILD_JOBS=2`.

```
cargo fmt --check                                                     → OK
cargo clippy --workspace --all-targets -- -D warnings                 → 0 warnings/errors
cargo clippy -p cirrus-storage --all-targets --features s3 -- -D warnings → 0 warnings/errors
cargo nextest run --workspace                                         → 282 tests run: 282 passed, 0 skipped
PROPTEST_CASES=10000 cargo nextest run --workspace --release          → 282 tests run: 282 passed, 0 skipped
cargo sim --regression                                                → skipped (pre-M4)
cargo sim --seeds 10000                                               → skipped (pre-M4)
```

**S3 contract suite.** It ran against the pinned MinIO, started with `scripts/s3-test-server.sh` in auto mode, which used the Homebrew binary. The server reported `RELEASE.2025-10-15T17-29-55Z (commit-id=9e49d5e7a648f00e26f2246f4dc28e6b07f8c84a)`.

```
CIRRUS_TEST_S3_ENDPOINT=http://127.0.0.1:9000 cargo nextest run -p cirrus-storage --features s3 --run-ignored only
  → 18 tests run: 18 passed, 86 skipped
cargo nextest run -p cirrus-storage --features s3
  → 86 tests run: 86 passed, 18 skipped
```

The server was stopped afterwards. No `minio server` process remains, and its data directory is empty.

**Test-time note.** `list_racing_removes_never_fails` does about 160 fsynced writes. It takes roughly 7 s in a debug build on this Mac.

## Not done / Needs owner action

- **Needs owner action: `.gitignore` has a change I did not make.** It adds the line `CALUDE.md`. That looks like a typo for `CLAUDE.md`, and it hides nothing that currently exists. I have left it as is. Please keep or revert it as you intend.
- `Cargo.lock` changed by one line: `cirrus-storage` gained the `cirrus-cache` dev-dependency.
- Not done: an offloading or `io_uring` `LocalDisk` for multi-threaded production runtimes. This is deferred to M6 (design decision 6).

## Files changed

`git status --short`:
```
 M .gitignore
 M CLAUDE.md
 M Cargo.lock
 M crates/cache/src/block_cache.rs
 D crates/cache/src/disk.rs
 M crates/cache/src/entry.rs
 M crates/cache/src/lib.rs
 M crates/cache/src/sim_disk.rs
 M crates/cache/tests/block_cache.rs
 M crates/engine/tests/recovery.rs
 M crates/runtime/src/lib.rs
 M crates/storage/Cargo.toml
 M crates/storage/src/lib.rs
 M docs/bugs.md
 M docs/design.md
 M docs/format.md
?? crates/runtime/src/disk.rs
?? crates/runtime/src/disk_contract.rs
?? crates/storage/src/local_disk.rs
?? docs/progress/phase-1-M3a.md
```

`git diff --stat` (tracked files only; the new files are 607 + 43 + 124 lines):
```
 .gitignore                        |  1 +
 CLAUDE.md                         | 16 +++++++++-------
 Cargo.lock                        |  1 +
 crates/cache/src/block_cache.rs   |  2 +-
 crates/cache/src/disk.rs          | 36 ------------------------------------
 crates/cache/src/entry.rs         | 18 ++++++++++++++++++
 crates/cache/src/lib.rs           |  6 +++---
 crates/cache/src/sim_disk.rs      | 13 ++++++++++++-
 crates/cache/tests/block_cache.rs | 30 ++++++++++++++++++++++++++++--
 crates/engine/tests/recovery.rs   |  3 ++-
 crates/runtime/src/lib.rs         |  4 ++++
 crates/storage/Cargo.toml         |  3 +++
 crates/storage/src/lib.rs         |  5 +++++
 docs/bugs.md                      | 34 ++++++++++++++++++++++------------
 docs/design.md                    | 32 +++++++++++++++++++++++++++-----
 docs/format.md                    | 10 ++++++++--
 16 files changed, 144 insertions(+), 70 deletions(-)
```

## Suggested commit (do NOT run it)

```
git add CLAUDE.md Cargo.lock crates/ docs/
git commit -m "M3a: LocalDisk, the real-filesystem DiskStore; DiskStore moves to cirrus-runtime

- DiskStore/DiskError move from cirrus-cache to cirrus-runtime, with a
  shared contract suite (disk_store_contract_tests!) run on SimDisk and
  LocalDisk.
- cirrus-storage/src/local_disk.rs (exempt module, CLAUDE.md §5): atomic
  entries (temp, fsync, rename, dir fsync), one flock owner per directory,
  temp cleanup on open.
- BlockCache over LocalDisk: restart, lower-limit and crash-leftover tests;
  real-thread B-8 single-flight regression test.
- Disk cache entries of another version are a tested miss (format.md).
- bugs.md: correct B-8 (no second fetch ever happened; the defect was an
  untestable re-check). CLAUDE.md §6.1: await-free races are not
  simulator scenarios.
- M3a ticked in CLAUDE.md §9.

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

`.gitignore` is left out on purpose: the `CALUDE.md` line isn't mine (see above).
