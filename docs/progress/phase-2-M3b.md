# Phase 2 — M3b: the compactor

## Summary

M3b is complete.
- A compactor process (`cirrus_engine::compactor`, binary `cirrus-compactor`) merges SSTs into size-tiered sorted runs while the writer keeps running.
- It fences itself with `compactor_epoch`, rebases over writer flushes, and tests "already applied" with a new monotone manifest field, `last_compaction_id`.
- That field is a manifest format change. The manifest format moved to v2 with a per-kind header version, and v1 manifests still read.
- A model-checked property test covers every `get` and scan under random interleavings of puts, deletes, flushes, compactions and restarts. It catches each of three deliberately wrong SST choices.
- The binary was run end to end against a real directory (`LocalFs`) and against the pinned MinIO.
- Two bugs are logged: B-9 (new) and B-10 (the Phase 1 one, now logged).

The working tree also still holds the uncommitted Phase 1 changes. "Files changed" separates the two phases.

## Done

| # | Requirement | How it's met | Tests |
|---|---|---|---|
| 1 | Merge only the oldest contiguous L0 SSTs plus the adjacent newest runs | `pick` takes all of L0 (the oldest suffix at commit time) plus a prefix of `sorted_runs`, and the output becomes the newest run. `apply` refuses to commit unless the inputs are still exactly that L0 suffix and run prefix (`CompactionConflict`). The argument that this is the only safe shape is in design.md §8.1, invariant (R) | `l0_always_goes_in_whole_with_a_prefix_of_runs`, `a_large_newest_run_stops_the_job_at_l0`, `apply_checks_epoch_first_then_the_marker_then_the_inputs` |
| 2 | Property test against a `BTreeMap`, which must fail on a wrong SST choice | `reads_match_the_model_under_any_interleaving`. After **every** step, every `get` plus a full scan and a range scan match the model. After every compaction, a fresh writer reading the compacted manifest must match too. At the end, structure is checked | Three wrong choices were injected; all were caught (see "Mutation testing") |
| 3 | Configurable size-tiered policy with documented defaults | `CompactionPolicy { l0_trigger: 4, size_ratio: 2, max_sorted_runs: 8, target_sst_bytes: 64 MiB }`. Defaults and rationale are in design.md §8.2, and each parameter is a CLI flag | 6 policy unit tests; `default_policy_is_documented` pins the documented values |
| 4 | Retry check uses the `last_compaction_id` marker | New manifest field (tag 10, format v2). `apply` checks `base.last_compaction_id ≥ job_id`, never output presence | `compactor_retry_after_writer_flush_does_nothing` (required name), `crash_after_an_ambiguous_commit_is_resolved_by_the_marker` |
| 5 | Rebase on top of the writer; never drop a concurrent L0 SST; both orders | The CAS edit is a function of the base. The writer only prepends to L0, and the compactor only touches the L0 suffix and the run prefix | `writer_flush_between_compactor_read_and_commit`, `compactor_commit_between_writer_flush_read_and_commit` (GatedStore-scripted), `apply_replaces_the_inputs_and_keeps_newer_l0` |
| 6 | Tombstones dropped only when the bottom-most run is an input | `Plan::drop_tombstones = (all runs taken)` | `a_tombstone_survives_while_an_older_version_sits_in_an_unmerged_run` (then it is dropped by a job that reaches the bottom) |
| 7 | Shadowed-versions assumption documented | design.md §8.4 and CLAUDE.md §4.8, marked "revisit if snapshots or checkpoints are added" | n/a |
| 8 | Compactor epoch fencing | `Compactor::open` CAS-bumps `compactor_epoch`. `apply` checks the epoch **before** the marker (design.md §8.3 explains why) | `a_stale_compactor_is_epoch_fenced`, `a_stale_compactors_pending_job_is_epoch_fenced` (the new compactor committed the *same* job id; the stale one must get `EpochFenced`, not `AlreadyApplied`) |
| 9 | Crash points | Outputs uploaded but no commit: orphan SSTs, and the next job works. Commit applied but response lost: resolved by token within the call, or by the marker afterwards. Table in design.md §8.5 | `crash_after_outputs_before_commit_leaves_orphans_and_the_next_job_works`, `ambiguous_compaction_commit_is_resolved_by_token`, `crash_after_an_ambiguous_commit_is_resolved_by_the_marker` |
| 10 | `flush_retry_after_compaction_moved_the_sst_does_nothing` still passes with the real compactor | The original (in `recovery.rs`) still passes. A twin uses the real `Compactor` | `flush_retry_after_real_compaction_moved_the_sst_does_nothing` |
| 11 | `cirrus-compactor` in `cirrus-cli`, real S3 or LocalFs; core stays deterministic | The binary supplies only a real store, wall clock, tokio timers and an OS-seeded `Rng`; all logic is in the restricted engine. `--store local:PATH` always; `s3:BUCKET` with `--features s3` | `the_binary_compacts_a_local_database`, `bad_usage_exits_64_and_a_bad_store_exits_1`, and against MinIO `the_binary_compacts_an_s3_database` (ignored, feature `s3`) |
| 12 | `cargo mutants --jobs 1` on the compaction code | See "Mutation testing" | |

**Supporting changes:**
- `Db::scan(start, end)`: same sources and order as `get`; needed by the property test.
- `Db::refresh_manifest()`: adopts a newer manifest, or fails with `EpochFenced` if a newer writer took over.
- `Error::CompactionConflict`.

## Design decisions

1. **Merge rule:** the oldest L0 SSTs plus the newest runs, with `get` keeping first-match order. Comparing seqs across all levels was rejected, because it costs a read of every level on every `get` (design.md §8.1).
2. **`last_compaction_id`, and why the version bump.** Adding a proto field is wire-compatible, but an old binary would decode a v2 manifest and drop tag 10 on its next commit, moving the marker backwards. So the manifest's header version went to 2, and old binaries now reject it.
   - **Versions are per kind** (`ObjectKind::format_version`): WAL stays 1, manifest is 2, and the SST footer stays 1. Bumping the shared `FORMAT_VERSION` would have changed WAL and SST bytes for no reason.
   - v1 manifests read as v2 with marker 0, which is exact: no v1 binary had a compactor.
   - The independent Python generator produced a new fixture, `manifest_v2.bin`. The v1 fixtures are byte-identical after regeneration, checked with sha1.
3. **Order of checks in the commit edit: epoch → marker → inputs.** With the marker first, a zombie whose job id was reused by the new compactor would be told `AlreadyApplied`. Checking the epoch first gives `EpochFenced`. A test pins this, and swapping the two checks fails 2 tests.
4. **Unknown commit outcome means the job is kept as pending** and retried as is on the next `compact()`, with the same outputs and no re-upload. `EpochFenced` and `CompactionConflict` drop it.
5. **The writer doesn't follow compactions automatically.** It sees them at its next flush (rebase) or through `refresh_manifest`. Reading a stale manifest is safe because inputs aren't deleted until GC. **For Phase 4:** GC must keep replaced inputs for the grace period (design.md §8.3).
6. **The S3 feature on `cirrus-cli` is opt-in** (`--features s3`), so `cargo build --workspace` doesn't compile the AWS SDK. `tokio` (rt + time only) is now a normal dependency of `cirrus-cli`, a binary crate, which CLAUDE.md §2 allows.
7. **The CLI uses exit code 64 for bad usage.** Exit 2 stays reserved for stubs.

## Bugs found

- **B-9 (docs/bugs.md).** `compactor::pick` summed SST sizes with `sum()`, which panics on overflow in debug and wraps in release. Found by the unit test `huge_sizes_saturate_instead_of_overflowing`, written with the code. Fixed with saturating addition.
- **B-10 (docs/bugs.md).** The Phase 1 `LocalDisk` temp-name `ENAMETOOLONG` bug. The Phase 1 report said I wouldn't log it, but the rule is that every bug gets an entry, so it is now logged.
- **Caught in my own work before it went anywhere:** design.md §8.3 first claimed that checking the marker first would let a zombie *commit*. That was wrong, because the epoch check would still stop it. I corrected the text and strengthened `a_stale_compactors_pending_job_is_epoch_fenced` to cover the one case where the order matters.

## Mutation testing

**Checking the property test with wrong SST choices.** Each mutation also relaxed `apply`'s input check to a presence check, so that only the model could catch it. All three were caught: at 1000 cases, and in 3 out of 3 runs at the default case count.

| Injected wrong choice | Result |
|---|---|
| Output run placed **below** the older runs | FAIL: `get k0` returned a stale value |
| Merge the **newest** half of L0, leaving older L0 SSTs above the output | FAIL: `get k1` returned a deleted key |
| Skip the newest run and merge an older one | FAIL: `get k2` returned a stale value |
| Control: relaxed check, correct choice | PASS |

The shrunk counterexamples were saved by proptest to `crates/engine/tests/compaction.proptest-regressions` and are replayed first on every run. The real code passes them.

**`cargo mutants -j 1 -p cirrus-engine -p cirrus-format -f crates/engine/src/compactor.rs -f crates/format/src/object.rs -f crates/format/src/manifest.rs`:**
`127 mutants tested in 3m: 4 missed, 94 caught, 28 unviable, 1 timeouts`

| Mutant | Resolution |
|---|---|
| `Debug for Compactor` → `Ok(Default)` | Added `debug_names_the_root_and_epoch` |
| `Debug for SstId` → `Ok(Default)` (pre-existing code) | Added `sst_id_debug_and_display_print_all_32_hex_digits` |
| `sst_from_pb`: `\|\|` → `&&` (pre-existing) | Added `each_sst_info_rule_rejects_alone`. The old test broke several rules at once, so it couldn't tell them apart |
| `Manifest::decode`: `<` → `<=` in the run-overlap check (pre-existing) | Added `sorted_run_ssts_may_not_share_a_boundary_key` |
| TIMEOUT: `WriteToken::generate` `!=` → `==` | Not a miss. The mutant loops forever waiting for an all-zero token, so every test that writes hangs, and the timeout is how it is detected |

Re-run of the closed misses: `24 mutants tested in 50s: 22 caught, 2 unviable`.

**`cargo mutants -j 1 -p cirrus-engine -f crates/engine/src/db.rs --re 'scan|refresh_manifest'`:**
`10 mutants tested in 23s: 1 missed, 9 caught`

| Mutant | Resolution |
|---|---|
| `refresh_manifest`: `>` → `>=` | **Equivalent.** Adopting a manifest whose version equals ours replaces it with the same immutable object: one version, one key, created once with `If-None-Match`. No test can tell the two apart |

**Two further hand-made checks:**
- Swapping the epoch and marker checks fails `a_stale_compactors_pending_job_is_epoch_fenced` and `apply_checks_epoch_first_then_the_marker_then_the_inputs`.
- The B-9 overflow fails `huge_sizes_saturate_instead_of_overflowing`.

## Full check

All commands ran with `CARGO_BUILD_JOBS=2`.

```
cargo fmt --check                                                       → OK
cargo clippy --workspace --all-targets -- -D warnings                   → 0 warnings/errors
cargo clippy -p cirrus-storage -p cirrus-cli --all-targets --features cirrus-storage/s3,cirrus-cli/s3 -- -D warnings → clean
cargo clippy -p cirrus-cli --all-targets --features s3 -- -D warnings   → clean (forced recheck after touching lib.rs)
cargo nextest run --workspace                                           → 317 tests run: 317 passed, 0 skipped
PROPTEST_CASES=10000 cargo nextest run --workspace --release            → 317 tests run: 317 passed, 0 skipped
PROPTEST_CASES=30000 (compaction property test only, release)           → passed (10.3 s; run time scales with the case count)
cargo sim --regression                                                  → skipped (pre-M4)
cargo sim --seeds 10000                                                 → skipped (pre-M4)
```

**The case-count fix.** At first I had pinned the property test to 128 cases with `with_cases(128)`, which silently overrides `PROPTEST_CASES`. I removed that, so it now uses proptest's default of 256 or the environment variable. Its run time grows linearly with the case count (10 cases → 0.01 s, 1000 → 0.34 s, 30000 → 10.3 s), so the setting takes effect.

**Live S3.** I started the pinned MinIO with `scripts/s3-test-server.sh`, which reported `RELEASE.2025-10-15T17-29-55Z (commit-id=9e49d5e7a648…)`.

```
CIRRUS_TEST_S3_ENDPOINT=http://127.0.0.1:9000 cargo nextest run -p cirrus-storage --features s3 --run-ignored only → 18 passed, 86 skipped
cargo nextest run -p cirrus-storage --features s3                        → 86 passed, 18 skipped
CIRRUS_TEST_S3_ENDPOINT=http://127.0.0.1:9000 cargo nextest run -p cirrus-cli --features s3 --run-ignored only    → 1 passed (the_binary_compacts_an_s3_database)
```

The server was stopped afterwards. No `minio server` process remains, and its data directory is empty.

## Not done / Needs owner action

- **Needs owner action, carried over from Phase 1:** `.gitignore` still has the `CALUDE.md` line I didn't add.
- **Phase 1 is still uncommitted in the working tree.** If you commit the phases separately, the file lists below say which is which. Phase 1 also touched `CLAUDE.md`, `docs/design.md`, `docs/bugs.md`, `docs/format.md` and `Cargo.lock`, so those mix both phases.
- **Not done (deliberately):** scheduling compaction from the writer process, and automatic manifest following in `Db`. The writer adopts compactions on its next flush, or explicitly through `refresh_manifest`. Read replicas (Phase 3) will poll.
- **S3 verification is against MinIO only, as before.** No AWS resources were used.

## Files changed

`git status --short` (Phase 2 items are marked ◆; the rest are Phase 1):
```
 M .gitignore                                   (not mine)
 M CLAUDE.md                                    ◆ + Phase 1
 M Cargo.lock                                   ◆ (cirrus-cli deps) + Phase 1 (1 line)
 M crates/cache/src/block_cache.rs
 D crates/cache/src/disk.rs
 M crates/cache/src/entry.rs
 M crates/cache/src/lib.rs
 M crates/cache/src/sim_disk.rs
 M crates/cache/tests/block_cache.rs
 M crates/cli/Cargo.toml                        ◆
 M crates/cli/src/bin/cirrus-compactor.rs       ◆
 M crates/cli/src/lib.rs                        ◆
 M crates/engine/src/db.rs                      ◆
 M crates/engine/src/error.rs                   ◆
 M crates/engine/src/lib.rs                     ◆
 M crates/engine/tests/recovery.rs
 M crates/format/proto/manifest.proto           ◆
 M crates/format/src/manifest.rs                ◆
 M crates/format/src/object.rs                  ◆
 M crates/format/tests/fixtures/gen_fixtures.py ◆
 M crates/runtime/src/lib.rs
 M crates/storage/Cargo.toml
 M crates/storage/src/lib.rs
 M docs/bugs.md                                 ◆ + Phase 1
 M docs/design.md                               ◆ + Phase 1
 M docs/format.md                               ◆ + Phase 1
?? crates/cli/tests/                            ◆ (compactor_bin.rs, 211 lines)
?? crates/engine/src/compactor.rs               ◆ (695 lines)
?? crates/engine/tests/compaction.proptest-regressions ◆ (proptest seeds; keep: they are the wrong-choice counterexamples)
?? crates/engine/tests/compaction.rs            ◆ (808 lines)
?? crates/format/tests/fixtures/manifest_v2.bin ◆ (238 bytes)
?? crates/runtime/src/disk.rs
?? crates/runtime/src/disk_contract.rs
?? crates/storage/src/local_disk.rs
?? docs/progress/                               phase-1-M3a.md, ◆ phase-2-M3b.md
```

`git diff --stat` (tracked files, both phases):
```
 .gitignore                                   |   1 +
 CLAUDE.md                                    |  34 +++---
 Cargo.lock                                   |   5 +
 crates/cache/src/block_cache.rs              |   2 +-
 crates/cache/src/disk.rs                     |  36 -------
 crates/cache/src/entry.rs                    |  18 ++++
 crates/cache/src/lib.rs                      |   6 +-
 crates/cache/src/sim_disk.rs                 |  13 ++-
 crates/cache/tests/block_cache.rs            |  30 +++++-
 crates/cli/Cargo.toml                        |  14 +++
 crates/cli/src/bin/cirrus-compactor.rs       | 140 +++++++++++++++++++++++-
 crates/cli/src/lib.rs                        | 154 +++++++++++++++++++++++++-
 crates/engine/src/db.rs                      |  57 +++++++++-
 crates/engine/src/error.rs                   |   5 +
 crates/engine/src/lib.rs                     |   4 +-
 crates/engine/tests/recovery.rs              |   3 +-
 crates/format/proto/manifest.proto           |   6 +-
 crates/format/src/manifest.rs                | 111 ++++++++++++++++---
 crates/format/src/object.rs                  |  61 ++++++++++-
 crates/format/tests/fixtures/gen_fixtures.py |  30 ++++--
 crates/runtime/src/lib.rs                    |   4 +
 crates/storage/Cargo.toml                    |   3 +
 crates/storage/src/lib.rs                    |   5 +
 docs/bugs.md                                 |  50 ++++++---
 docs/design.md                               | 155 +++++++++++++++++++++++++--
 docs/format.md                               |  37 +++++--
 26 files changed, 868 insertions(+), 116 deletions(-)
```

## Suggested commit (do NOT run it)

If Phase 1 is committed first (its suggested commit is in `phase-1-M3a.md`), then:

```
git add CLAUDE.md Cargo.lock crates/cli crates/engine crates/format docs/bugs.md docs/design.md docs/format.md docs/progress/phase-2-M3b.md
git commit -m "M3b: compactor process (size-tiered runs, CAS rebase, epoch fencing)

- cirrus_engine::compactor: pick (oldest L0 + newest runs only, design.md
  §8.1), merge (newest version per key; tombstones dropped only with the
  bottom-most run), commit edit apply (epoch -> last_compaction_id marker
  -> inputs check); pending-job retry on unknown outcomes.
- Manifest format v2: last_compaction_id (tag 10). Header format_version is
  now per object kind (WAL 1, manifest 2); v1 manifests still decode.
  New golden fixture manifest_v2.bin from the independent generator.
- Db::scan and Db::refresh_manifest.
- cirrus-compactor binary (LocalFs; S3 with --features s3).
- Tests: scripted writer/compactor interleavings in both orders, crash
  points, epoch fencing, tombstones, and a model-checked property test
  shown to catch three wrong SST choices.
- bugs.md: B-9 (size-sum overflow in pick), B-10 (LocalDisk temp names).

Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>"
```

If you commit both phases at once, combine the two `git add` lists and leave `.gitignore` out.
