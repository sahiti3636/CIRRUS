# Bug log

Bugs found in Cirrus, with how each was found (CLAUDE.md §7.5). Each entry records:

- **Found by / seed and fault config**
- **Symptom**
- **Root cause**
- **Fix (commit)**
- **Invariant that caught it**

Every simulator-found fix also appends its seed to `tests/regression_seeds.txt`.

**Commits.** The repository is not under version control yet: git is handled by the project owner. Until it is, "Fix" names the change and the test that pins it, and the commit field reads "uncommitted".

---

## Found by the simulator

None yet. The simulator lands in M4.

---

## Found before the simulator

These came from design review, test planning, mutation testing, and the first run against a live MinIO during M2. No seed applies. Each entry says where in the lifecycle it was caught, and whether it ever existed in code.

### B-1. GC deleting a superseded fencing object lets a zombie acknowledge lost writes

- **Found by:** reasoning while writing design.md §4.2 in M2b, then reproduced by a deliberate negative test. It never reached GC code (GC is M3), but the rule in CLAUDE.md §4.9 was ambiguous ("the fencing WAL object", singular).
- **Symptom (reproduced):** `W1` is fenced by `W2` at id 3, then `W2` by `W3` at id 4. If object 3 is deleted, paused `W1`'s create-only PUT at 3 succeeds and `W1` acknowledges a write that `W3` never replays: an acknowledged write is lost.
- **Root cause:** a zombie's next WAL id is always the fence id of the writer that fenced it. The fence works only while that object exists, and a zombie can be any number of takeovers behind.
- **Fix (uncommitted):** CLAUDE.md §4.9 now says GC never deletes **any** fencing object (57 bytes, identifiable from LIST metadata). design.md §4.2 has the corrected safety argument. Pinned by `deleting_a_superseded_fence_object_would_let_a_zombie_ack`, a negative control asserting the bad outcome, and `zombie_two_takeovers_behind_is_still_fenced_by_the_retained_fence_object`.
- **Invariant:** no lost acknowledged writes; fencing.

### B-2. Fence id chosen by LIST alone can reuse ids that replay skips

- **Found by:** code review of `WalWriter::open` in M2b, before any test exercised it.
- **Symptom (hypothetical):** if GC has deleted every WAL object `≤ replay_after_wal_id`, LIST returns max 0. The new writer fences at 1 and writes ids replay will skip, so its acknowledged writes are lost on the next recovery.
- **Root cause:** the fence id ignored the manifest's `replay_after_wal_id`.
- **Fix (uncommitted):** the fence id is `max(listed max, replay_after_wal_id) + 1` (CLAUDE.md §4.4). Pinned by `fence_respects_replay_floor_even_if_wal_prefix_is_empty`.
- **Invariant:** no lost acknowledged writes.

### B-3. Replay could skip a write that shared a WAL batch with the frozen memtable

- **Found by:** design review while writing design.md §6.2, before the flush code was written. It never existed in code.
- **Symptom (hypothetical):** writes `a` (memtable `F`) and `b` (the next memtable) land in the same WAL object `i`, because `F` was frozen while that batch was still open. A flush of `F` that set `replay_after_wal_id = i` (as in "`F`'s last WAL id") would make recovery skip object `i`, losing `b`, an acknowledged write.
- **Root cause:** a WAL object can hold records from two memtables, so "the frozen memtable's last WAL id" isn't a safe replay horizon.
- **Fix (uncommitted):** at freeze, record `replay_after = wal_id_of(open_ticket) − 1`: one below the lowest id any *later* record can land in. That replays at most one extra object, whose duplicates are deduplicated. Pinned by `freeze_inside_a_shared_wal_batch_loses_nothing`.
- **Invariant:** no lost acknowledged writes.

### B-4. A retried flush uploaded and committed a second SST

- **Found by:** planning the crash-point tests in M2c. It was in code briefly: the first `flush_memtable` was written without it.
- **Symptom:** a flush whose manifest commit outcome was unknown was retried. The retry built a *new* SST under a new id. The "already applied" check looked for its own id, so if the first commit had landed, L0 referenced the same data twice and the store held two copies.
- **Root cause:** the retry didn't remember which SST it had already uploaded, so the idempotence check had nothing stable to recognize.
- **Fix (uncommitted):** the frozen memtable records its uploaded `SstInfo`, and a retry recommits that same SST. Pinned by `flush_retried_after_unknown_commit_outcome_is_idempotent`: no extra manifest version, no second SST. B-6 later replaced the check itself.
- **Invariant:** structure (each SST referenced once); also wasted PUT cost.

### B-5. `next_seq += 1` → no-op went undetected: seq uniqueness was never tested

- **Found by:** `cargo-mutants` on `crates/engine/src/db.rs` in M2c. **This was a test-coverage gap, not a defect in the code**: the code was correct.
- **Symptom:** the mutant `next_seq += 1` → `next_seq *= 1` gives every write the same seq, and all 18 recovery tests still passed. A sibling mutant (`max replayed seq + 1` → `* 1`) made the first write after recovery reuse a replayed seq; also undetected.
- **Root cause (of the gap):** reads looked correct anyway, because same-key inserts with an equal internal key replace each other in the memtable. No test asserted that seqs are unique and increasing, even though "newest wins" depends on it and the SST writer rejects equal `(user_key, seq)`.
- **Fix (uncommitted):** `seqs_are_unique_and_increasing_within_and_across_writers` and `next_seq_covers_a_write_the_fenced_writer_acked_just_before_the_fence`. Both mutants are now caught.
- **Invariant:** seq uniqueness, which "no phantom writes" and newest-version reads depend on.

### B-6. The flush "already applied" check tested SST presence in L0, which compaction removes

- **Found by:** review of M2c by the project owner. **This was a real bug in code.** Confirmed by writing the test first: it failed, committing manifest v4 that re-added the SST.
- **Symptom:**
  1. A flush commit lands but its response is lost.
  2. The compactor moves that SST from L0 into a sorted run.
  3. The writer retries, doesn't find its id in L0, and commits it into L0 again.

  The result is a duplicate reference to one SST. GC could later delete it while the manifest still references it.
- **Root cause:** an idempotence check based on the *presence* of something a later edit (compaction) can remove.
- **Fix (uncommitted):** a monotone marker. The new manifest field `flushed_seq` (protobuf tag 9) is advanced only by writer flushes. A flush is already applied iff `base.flushed_seq ≥ memtable.max_seq`. The general rule, with a marker per edit type (including the compactor's planned `last_compaction_id`), is in design.md §6. Pinned by `flush_retry_after_compaction_moved_the_sst_does_nothing`. Mutation-checked: restoring the old presence check fails exactly that test.
- **Invariant:** structure (each SST referenced once; GC never deletes a referenced object).

### B-7. `S3Store::get_range` sent an invalid HTTP range for zero-length reads at a non-zero offset

- **Found by:** the shared contract suite (`get_range_is_exact_or_out_of_range`), on the first run against a live MinIO (RELEASE.2025-10-15T17-29-55Z) in M2d. **This was a real bug in code**, invisible until a real store ran: `SimObjectStore` and `LocalFs` don't go through HTTP.
- **Symptom:** `get_range(k, 10, 0)` on a 10-byte object returned `OutOfRange { size: 10 }` instead of an empty body (contract: an empty range at or inside the end is `Ok(empty)`). `get_range(k, 3, 0)` failed the same way.
- **Root cause:** the zero-length guard was `offset.checked_add(len).and_then(|e| e.checked_sub(1))` returning `None`, and that only underflows at offset 0. Elsewhere the adapter sent `Range: bytes=10-9`. MinIO answers that with 416, which the adapter (correctly, for a real 416) turned into `OutOfRange`. A server following RFC 9110's other option would ignore the range and return the whole object, which also isn't empty.
- **Fix (uncommitted):** `len == 0` is tested on its own and answered from HEAD (`offset ≤ size` → empty, else `OutOfRange`). Overflow of the range end is handled separately. The contract suite now passes against MinIO, 18/18.
- **Invariant:** the store contract (design.md §3: exact range or `OutOfRange`). The engine reads a 56-byte header and SST byte ranges, which are never zero-length today, so no engine path was affected yet.

### B-8. Block-cache single-flight relied on a re-check no test could reach (corrected in Phase 1)

- **Found by:** `cargo-mutants` on `cirrus-cache` in M3a. The mutant `== → !=` in the leader's memory re-check (`BlockCache::fill`) survived.
- **Correction.** The first version of this entry said the old code could fetch a block twice. That was wrong. Re-reading the old code during Phase 1 showed the re-check did its job:
  1. Reader X misses memory.
  2. Leader L, for the same block, fills memory and removes its flight.
  3. X finds no flight and becomes a new leader. Its first step, the re-check, finds the block in memory, and X returns it without a fetch.

  So there was never a second fetch, and no wrong data or extra cost ever happened. The real defect was in testability. The one line that kept "concurrent misses cost exactly one fetch" true could only run when another thread landed between two lock sections. No deterministic test could reach it, so the mutant survived, and a later edit could have deleted the line without any test failing.
- **Root cause:** the memory check and the flight lookup were two separate critical sections. The gap between them was covered by a re-check that only a real multi-threaded race could exercise.
- **Can the simulator force it? No.** The window (X between its memory check and its flight lookup, or L between filling memory and removing its flight) has no `.await` inside it. A single-threaded cooperative scheduler, including the M4 simulator, only switches tasks at an `.await`, so no schedule can put a task in that window. Only real OS threads can. CLAUDE.md §6 records this, so M4 doesn't plan a scenario for it.
- **Fix (uncommitted):**
  - `hit_join_or_lead` makes hit, join or lead one decision under the flights lock.
  - Leaders fill memory before removing their flight.
  - The re-check is gone (design.md §7), and every branch is now covered by deterministic tests.
  - The same mutation round also added tests for gaps that weren't bugs:
    - waiters with distinct wakers are all woken (`every_waiter_is_woken`);
    - same-offset reads of different lengths, from a waiter and from disk;
    - `SimDisk` fault semantics, including bit flips that must change the byte, even on `0xFF`.
- **Regression test (Phase 1):** `local_disk::tests::with_block_cache::b8_concurrent_misses_on_one_block_cost_one_fetch_memory_only` in `cirrus-storage`, the only crate allowed to spawn real threads (CLAUDE.md §5).
  - Setup: 200 rounds, each with 8 threads released by a barrier onto one fresh block. Rounds alternate a 2 ms fetch and an instant one.
  - Assertion: every block is fetched exactly once.
  - Checked by reintroducing the gap: with the memory check moved back outside the flights lock and no re-check, the test failed 3 runs out of 3, with 2–5 duplicate fetches per run.
  - The `..._with_local_disk` variant also asserts zero disk hits, which rules out a second leader. It can't catch this particular ordering bug, though: the leader fsyncs its disk entry between filling memory and removing its flight, so a late thread always finds the flight and joins it.
- **Invariant:** single-flight (one object-store read per burst of misses on a block); cost, not correctness.

### B-9. Compaction policy summed SST sizes with unchecked addition

- **Found by:** the unit test `huge_sizes_saturate_instead_of_overflowing`, written alongside `compactor::pick` in M3b, before the code ever ran against a database.
- **Symptom:** `pick` on a manifest whose SST sizes add up past `u64::MAX` panicked in debug builds ("attempt to add with overflow"). In release builds it would wrap instead, and the size-tiered decision ("does this run join the job?") would compare against a tiny wrapped total.
- **Root cause:** `iter().map(|s| s.size).sum()` over sizes read from the manifest. A decoded manifest is checksum-valid, but nothing bounds its `size` fields. A real database won't reach 2⁶⁴ bytes, but a damaged or hostile manifest that passes its crc could, and the compactor must not panic on it.
- **Fix (uncommitted):** sizes add with `saturating_add` (`total_bytes`), and so does the job's running total.
- **Invariant:** library code never panics on input (CLAUDE.md §7.6).

### B-10. `LocalDisk` temp-file names could exceed the OS file-name limit

- **Found by:** the test `names_that_are_not_plain_files_are_rejected` (Phase 1, M3a), the first time it ran. The Phase 1 report mentioned this bug but didn't log it. It is logged here because every bug gets an entry.
- **Symptom:** writing an entry whose name was 255 bytes, the longest the `DiskStore` contract allows, failed with `ENAMETOOLONG` (`File name too long (os error 63)` on macOS).
- **Root cause:** the temp name was `{name}.{pid}.{seq}`: the entry's name plus a suffix, which went past the 255-byte limit.
- **Fix (uncommitted):** temp names are `tmp/{seq:016x}.tmp`, a fixed length that doesn't depend on the entry name. The directory lock makes this process the only writer in `tmp/`, so the pid isn't needed.
- **Invariant:** the `DiskStore` name rule (1–255 bytes) is fully supported by every implementation.

### B-11. The GC age rule, as specified, doesn't protect a replica reading compaction inputs

- **Found by:** design review while writing docs/design.md §9.3 (M3c, read replicas). Never in code: GC (M3d) isn't implemented yet. No seed.
- **Symptom (on paper):** under CLAUDE.md §4.9, an object may be deleted when no retained manifest references it and `store_now − object.LastModified > grace + 1 s`. Take an SST written an hour ago. A compaction drops it in manifest `u`; a few quick flushes push `u−1` out of the `gc_manifest_retention` window; GC runs. The SST is unreferenced and an hour old, so it is deleted, while a replica that last polled one second before `u` committed still holds `u−1` and reads it. The replica's reads then fail with `NotFound` well within the grace period.
- **Root cause:** the rule measures the age of the **object**, but what a reader on an older manifest needs is time since the object became **unreferenced**. These are the same only for objects that were never referenced (orphans). Retention by manifest count doesn't fix it, because versions can advance faster than a replica polls.
- **Fix (uncommitted, design only):** docs/design.md §9.3 states the requirement for M3d: an SST dropped by manifest `u` may be deleted only once `store_now − LastModified(manifest u) > grace + 1 s`, in addition to the existing rules. That timestamp is still the store's clock, so §5's argument about clock skew carries over. The exact GC rule, its proof and its tests are Phase 4 work. CLAUDE.md §4.9 is not edited yet: the conflict is flagged for the owner.
- **Invariant:** GC never deletes an object referenced by a manifest a live reader holds, under any clock skew (CLAUDE.md §6.4, structure checker).
