# Phase 3: M3c, read replicas

## Summary

Read replicas are built and tested. `cirrus_engine::Replica` loads the newest manifest, serves `get` and `scan` from the SSTs that manifest references, and refreshes by polling (`refresh`, `follow`). Its manifest version never goes backwards, it keeps serving while it loads the next manifest, and it never writes to the store. The SST read path now lives in one module, `read.rs`, which both `Db` and `Replica` use. The binary `cirrus-reader` works with both `local:` and `s3:` stores.

There is one design finding (B-11). The GC age rule in CLAUDE.md §4.9 measures an object's age from the object's own timestamp. That doesn't protect a replica that is still reading compaction inputs. docs/design.md §9.3 states what M3d must guarantee instead. The rule itself is not changed and is left for the owner to decide (see "Needs owner action").

## Done

| Requirement | How it's met | Tests |
|---|---|---|
| Poll the manifest every `manifest_poll_interval`; read only SSTs; no WAL tailing | `Replica::follow` loops: `refresh`, report the outcome, then sleep `manifest_poll_interval` (default 1 s) through the injected `Sleep`. Reads go through `read::point_candidates`, `get_in`, `sources` and `range` over the held manifest only. | `follow_polls_every_interval_and_reports_every_outcome`, `a_replica_sees_a_write_once_its_flush_is_committed`, `get_and_scan_read_flushed_data_and_change_nothing` (cli: an acknowledged but unflushed write is invisible) |
| The version never goes backwards, even when LIST or GET returns an older manifest | `refresh` adopts a manifest only if its version is strictly higher than the held one. It checks this first, then again under the lock that swaps the manifest in. Otherwise it returns `Refresh::Stale` and changes nothing. A GET whose body version differs from its key is rejected (`ManifestMismatch`). | `the_version_never_goes_backwards_when_a_list_lags`, `a_get_that_returns_another_manifest_is_rejected_and_nothing_changes`, `a_refresh_overtaken_by_a_newer_one_does_not_go_back`, and the proptest `replica_reads_match_the_manifest_it_holds_and_never_go_back` |
| Keep serving from the current manifest while loading the next | The new SSTs are opened before the lock is taken; the swap itself is a pointer change. Readers the new manifest no longer needs are then dropped; reads already in progress keep theirs alive. | `a_replica_keeps_serving_while_it_loads_the_next_manifest` (the new SST's tail read is held at a gate while `get` and `scan` answer from the old manifest) |
| Document the dependency on GC's grace period | docs/design.md §9.3 says what M3d must guarantee and what a replica sees if it doesn't refresh for longer than the grace period: `NotFound` errors, never wrong data. | `a_replica_on_an_old_manifest_needs_the_compacted_inputs` |
| Replicas never write | Only LIST, GET and ranged GETs reach the store. A spy store counts writes: 0 across open, refresh, follow, get and scan, while a writer and a compactor are busy. | `a_replica_never_writes`; the proptest checks the write count is 0; the cli test checks every file's size and modification time are unchanged |
| Wire it into `cirrus-cli` as `cirrus-reader` | `--store local:PATH\|s3:BUCKET [--root P] (--get K \| --scan [--start K] [--end K] \| --follow [--poll-ms N])`. Output uses `escape_ascii`. Exit codes: absent key → 1, store error → 1, bad usage → 64. | `reader_bin.rs`: get/scan, follow (a real child process sees a new manifest), usage errors; `the_binary_reads_an_s3_database` (ignored, live MinIO: passed); unit test `modes_parse_and_conflicts_are_rejected` |
| Docs | design.md §9 (9.1–9.6), status line set to M3c; CLAUDE.md §0, §4.9 (pointer to B-11), §8 (reader commands), §9 (M3c ticked) | |

## Design decisions

- **One shared read path (`read.rs`).** `SstSet` caches open SST readers and opens missing ones on demand. `Db` was refactored onto it, so the writer and the replicas share read order and lookup code. Behaviour is unchanged: all 81 engine tests that existed before still pass.
- **The version check runs twice.** It runs once before loading, to ignore a lagging LIST or GET, and once under the lock, to ignore a slower concurrent refresh. design.md §9.2 explains why each is needed. The overtaken-refresh test fails if the second check is removed.
- **Refresh errors are not fatal.** `follow` passes every outcome to its callback and keeps polling. The replica keeps serving what it holds. `cirrus-reader --follow` prints errors to stderr and exits only if stdout is gone.
- **Dropping readers is only a performance matter.** If two refreshes interleave, one may drop a reader the other just opened. `SstSet::get` reopens it at the cost of one tail read; results are unaffected.
- **Default poll interval is 1 s.** One LIST plus one GET per second is cheap, and it is far shorter than the 10-minute default grace period.

## Bugs found

- **B-11 (design, not in code):** the GC age rule as specified doesn't protect a replica that reads compaction inputs. It measures the object's age, but what matters is how long ago the object stopped being referenced. Full entry in docs/bugs.md; the requirement for M3d is in design.md §9.3.
- No code bugs were found. One test assertion was wrong at first: with zero backoff, retry sleeps looked the same as poll sleeps. The test now uses a 1 ms backoff and checks the exact sleep sequence.

## Mutation testing

`cargo mutants --jobs 1 -p cirrus-engine -f crates/engine/src/replica.rs -f crates/engine/src/read.rs`:
- First run: **51 mutants: 31 caught, 1 missed, 19 unviable.**
- The miss was `<impl Debug for Replica>::fmt → Ok(Default::default())`. The new test `debug_names_the_root_and_the_held_version` closes it.
- Rerun of that mutant: **1 caught.** 0 misses remain.

## Full check

| Step | Result |
|---|---|
| `cargo fmt --check` | OK |
| `cargo clippy --workspace --all-targets -- -D warnings` | clean |
| `cargo clippy -p cirrus-storage -p cirrus-cli --all-targets --features cirrus-storage/s3,cirrus-cli/s3 -- -D warnings` | clean (run again after `touch crates/storage/src/lib.rs` so storage was re-checked) |
| `cargo nextest run --workspace` | 333 passed, 0 skipped |
| `PROPTEST_CASES=10000 cargo nextest run --workspace --release` | 333 passed |
| S3 contract suite (pinned MinIO `RELEASE.2025-10-15T17-29-55Z`, commit `9e49d5e7a648`): `cargo nextest run -p cirrus-storage --features s3 --run-ignored only` | 18 passed |
| `cargo nextest run -p cirrus-storage --features s3` | 86 passed, 18 skipped |
| `cargo nextest run -p cirrus-cli --features s3 --run-ignored only` | 2 passed (`the_binary_reads_an_s3_database`, `the_binary_compacts_an_s3_database`) |
| `cargo sim --regression`, `cargo sim --seeds 10000` | skipped (pre-M4) |

After the run, the MinIO server was stopped (`pgrep` finds nothing) and its data directory is empty.

## Not done / Needs owner action

- **Needs owner action, B-11 / CLAUDE.md §4.9.** The GC rule needs a second age: an SST dropped by manifest `u` can be deleted only once `store_now − LastModified(manifest u) > grace + 1 s`. I added a pointer in §4.9 but did not rewrite the rule. Please confirm the direction before Phase 4 designs it.
- Not done in the MVP: a replica doesn't measure its own staleness against the grace period (design.md §9.3). Operators would alert on repeated refresh errors.
- From earlier phases, still open: `.gitignore` has a `CALUDE.md` line I didn't add. It's left untouched for you.
- Phases 1 and 2 are still uncommitted, so the working tree mixes all three phases.

## Files changed

Phase 3 files only (the rest of `git status --short` belongs to Phases 1 and 2):

```
?? crates/engine/src/read.rs              (new, 152 lines: shared SST read path)
?? crates/engine/src/replica.rs           (new, 212 lines)
?? crates/engine/tests/replica.rs         (new, 705 lines: 12 tests + proptest)
?? crates/cli/tests/reader_bin.rs         (new, 265 lines)
 M crates/cli/src/bin/cirrus-reader.rs    (stub → binary, 252 lines)
 M crates/engine/src/db.rs                (refactored onto read.rs)
 M crates/engine/src/lib.rs               (mod read; pub mod replica; re-exports)
 M docs/design.md                         (§9, status line, §8.3 wording)
 M docs/bugs.md                           (B-11)
 M CLAUDE.md                              (§0, §4.9 pointer, §8, §9)
 A docs/progress/phase-3-M3c.md
```

Whole tree: `git diff --stat` reports 27 files changed, 1196 insertions(+), 181 deletions(-). That counts tracked files only, across Phases 1–3.

## Suggested commit (do NOT run it)

Commit Phases 1 and 2 first (see their reports), then:

```
git add crates/engine/src/read.rs crates/engine/src/replica.rs crates/engine/src/db.rs \
        crates/engine/src/lib.rs crates/engine/tests/replica.rs \
        crates/cli/src/bin/cirrus-reader.rs crates/cli/tests/reader_bin.rs \
        docs/design.md docs/bugs.md CLAUDE.md docs/progress/phase-3-M3c.md
git commit -m "M3c: read replicas and cirrus-reader

Replicas poll the manifest, read only SSTs, never write, and never move
their manifest version backwards (checked before loading and again under
the swap lock). Db and Replica share the SST read path (read.rs).
Documents the GC grace dependency and logs B-11: the object-age GC rule
alone doesn't protect replicas reading compaction inputs."
```

(design.md, bugs.md and CLAUDE.md also contain Phase 1–2 edits. If those phases are committed first, this commit picks up only the Phase 3 changes.)
