# Phase 4: M3d, garbage collection using the store clock

## Summary

GC is built, tested and running in the compactor process behind `--gc`. `cirrus_engine::Gc::run`:
- reads the store's clock from a probe object;
- protects every manifest a reader could still be on;
- commits a fencing copy of the newest manifest before deleting any SST;
- deletes orphan SSTs, replayed WAL objects (never fencing objects) and old manifests, idempotently and in a crash-safe order.

Designing it turned up three protocol problems, all fixed in code with tests:
- **B-11:** the age rule didn't protect replicas reading compaction inputs.
- **B-12:** a slow commit could reference an SST that GC had deleted as an orphan.
- **B-13:** deleting old manifests let a stale commit "succeed" by re-creating a deleted version.

M3 is complete.

## Done

| Requirement | How it's met | Tests (`crates/engine/tests/gc.rs` unless noted) |
|---|---|---|
| Age only by the store's clock, `> grace + 1 s` | `store_now()` overwrites `gc/clock-probe` and HEADs it; every age is `store_now − LastModified` (`old_enough`, strict `>`) | `gc_respects_store_clock_not_process_clock` (GC clock ±1 day: identical decisions), `gc_rounding_margin`, unit tests in `gc.rs` |
| Never delete what a retained manifest references | Protected floor = `min(latest − retention + 1, held_from)`; SSTs referenced by any protected manifest are kept | `gc_never_deletes_a_referenced_object` (retention 1, 2, 5) |
| Keep what a reader on an older manifest needs within the grace period (B-11) | `held_from`: the newest manifest already older than grace + 1 s; everything from it up is protected | `gc_keeps_objects_a_reader_on_an_old_manifest_needs_within_grace`, proptest `gc_never_loses_data_or_breaks_a_reader_within_grace` (uncached replica) |
| Orphans from crashed flushes and compactions are collected | Unreferenced SSTs older than grace + 1 s, after the fencing commit | `gc_deletes_orphan_sst_from_crashed_flush_after_grace`, `gc_deletes_orphan_compaction_outputs_after_grace` |
| A late commit can't reference a deleted SST (B-12) | `commit_deadline` on flushes and compactions (default 5 min), checked on every commit attempt; GC's fencing commit forces any in-flight commit to rebase and re-check | `a_late_flush_commit_never_references_an_sst_gc_deleted`, `a_flush_retry_past_its_deadline_uploads_a_new_sst`, `a_compaction_retry_past_its_deadline_is_replanned`, `gc_skips_sst_deletion_when_the_manifest_moves_during_the_run`, `a_flush_commit_exactly_at_its_deadline_still_commits`, `a_compaction_commit_that_rebases_checks_its_deadline`, `a_compaction_retry_exactly_at_its_deadline_reuses_its_outputs` |
| Deleting manifests can't revive an old version (B-13) | Manifests deleted in ascending order only; `manifest::commit` HEADs its base after a successful create and treats a missing base as a lost race | `a_commit_on_a_base_gc_deleted_rebases_instead_of_reviving_an_old_version` |
| Never delete the latest manifest or any fencing WAL object | Latest is excluded explicitly; WAL objects of exactly 57 bytes (`FENCE_OBJECT_BYTES`) are never candidates; WAL ids must be `≤ replay_after_wal_id` | `gc_never_deletes_latest_manifest_or_fencing_wal`, unit test `a_fencing_wal_object_is_exactly_fence_object_bytes` |
| Crash in the middle of a GC run | Deletes are idempotent; the next run finishes the job | `a_crash_in_the_middle_of_a_gc_run_is_finished_by_the_next` |
| Wire GC into a binary | `cirrus-compactor --gc [--gc-grace-secs N] [--gc-retention N] [--gc-interval-ms N] [--commit-deadline-secs N]`; grace must exceed the deadline (exit 64 otherwise) | `crates/cli/tests/compactor_bin.rs::the_binary_runs_gc_with_the_gc_flag` |
| Docs | design.md §10 (10.1–10.7), §5 marked implemented; bugs.md B-11 (fix), B-12, B-13; CLAUDE.md §0, §4.9, §8, §9 | |

## Design decisions

- **GC runs inside the compactor process** and its fencing commit uses `Role::Compactor`. A new role would have been a manifest header format change; GC copies the manifest it fences unchanged (same epochs), so it never steals the compactor's epoch.
- **Commit deadline 5 min by default,** half the default 10-minute grace period. `cirrus-compactor` refuses a grace period that isn't larger than the deadline.
- **The protected floor** (`held_from`) protects every manifest that was the newest at any time within the grace period. A replica that refreshes at least once per grace period can't lose an SST it is reading (design.md §10.2). A replica that doesn't refresh for longer sees `NotFound` errors, never wrong data (§9.3).
- **The base-HEAD check (B-13)** costs one HEAD per manifest commit. It was chosen over "never delete manifests", which would grow forever, and over "GC never deletes the version right after a reader's", which needs GC to know about readers.

## Bugs found

- **B-11** (found in Phase 3; fixed here): the age rule alone didn't protect replicas.
- **B-12:** a slow commit vs. orphan deletion (design review; reproduced by a test).
- **B-13:** manifest revival (design review; reproduced by a test).

Details in docs/bugs.md. All three were found before any simulator existed; the simulator now re-checks them (Phase 5).

## Mutation testing

`cargo mutants --jobs 1` on `gc.rs`, plus the deadline code in `db.rs` and `compactor.rs` and the base check in `manifest.rs`:
- **First run:** 112 mutants: 86 caught, **8 missed**, 18 unviable. The misses were deadline comparisons at exactly the deadline (`>` vs `>=`, twice), a deleted `!` in the compactor's deadline check, the probe key, GC's `Debug` impl, two operators in the manifest-retention condition, and the cache-retain bound.
- **Closing them:** the five new tests listed in the table (`…exactly_at_its_deadline…`, `a_compaction_commit_that_rebases_checks_its_deadline`, `the_probe_key_is_the_documented_layout`, `gc_reads_each_manifest_once`), plus stronger assertions in `gc_never_deletes_a_referenced_object`.
- **Rerun:** 112 mutants: **94 caught, 0 missed, 18 unviable.**

**Negative control** for the property test: with B-11 re-introduced it fails 3 of 3 runs at 2000 cases. The first version used a cached replica and passed with the bug, which is why the replica is uncached.

## Full check

Run on the final tree (after Phase 5, which touched the same files):

| Step | Result |
|---|---|
| `cargo fmt --check` | pass |
| `cargo clippy --workspace --all-targets -- -D warnings` | pass |
| `cargo nextest run --workspace` | 373 passed, 0 failed |
| `PROPTEST_CASES=10000 cargo nextest run --workspace --release` | 373 passed (the env var is honoured: the GC proptest takes 0.14 s at 256 cases and 3.9 s at 10 000) |
| `cargo sim --regression`, `cargo sim --seeds 10000` | pass (they became required in Phase 5) |
| MinIO suites, s3 clippy | see the Phase 5 report |

## Not done / Needs owner action

- Nothing blocking.
- `crates/engine/tests/gc.proptest-regressions` was created by the B-11 negative control. It records the failing case so proptest re-tries it first. **Commit it.**

## Files changed

- `crates/engine/src/gc.rs` (rewritten)
- `crates/engine/src/manifest.rs` (base check)
- `crates/engine/src/db.rs` (commit deadline)
- `crates/engine/src/compactor.rs` (commit deadline)
- `crates/engine/src/error.rs` (`CommitDeadline`, `GcRaced`)
- `crates/engine/src/lib.rs`
- `crates/engine/tests/gc.rs`, `crates/engine/tests/gc.proptest-regressions` (new)
- `crates/cli/src/bin/cirrus-compactor.rs`, `crates/cli/tests/compactor_bin.rs`
- `docs/design.md`, `docs/bugs.md`, `CLAUDE.md`

## Suggested commit (do NOT run)

```
git add crates/engine/src/{gc,manifest,db,compactor,error,lib}.rs crates/engine/tests/gc.rs \
        crates/engine/tests/gc.proptest-regressions crates/cli/src/bin/cirrus-compactor.rs \
        crates/cli/tests/compactor_bin.rs docs/design.md docs/bugs.md docs/progress/phase-4-M3d.md
git commit -m "M3d: GC with the store clock, commit deadline (B-12), manifest revival check (B-13)"
```

Phases 4–8 overlap in `db.rs`, `design.md` and `bugs.md`, so committing everything at once (as planned) is simpler than splitting by phase; see the final report.
