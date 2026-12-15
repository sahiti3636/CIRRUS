# Bug log

Bugs found in Cirrus, with how each was found (CLAUDE.md §7.5). Each entry records:

- **Found by / seed and fault config**
- **Symptom**
- **Root cause**
- **Fix (commit)**
- **Invariant that caught it**

Every simulator-found fix also appends its seed to `tests/regression_seeds.txt`.

**Commits.** The project owner does all git operations. A fix that isn't committed yet says "uncommitted", and its "Fix" field names the change and the test that pins it. Replace that with the commit id once it lands.

---

## Found by the simulator

- **Engine bugs:** B-14 (dirty reads on the writer) and B-15 (a stale opener fences the WAL behind a newer writer). Both were found in the first sweeps of M4.
- **Simulator bugs:** S-1 … S-4, bugs in the harness itself.

Their entries come after B-1 … B-13 (below), so the numbering stays in order. B-16, a race in the dev store found by CI, is last. After those fixes, a 1 000 000-seed sweep with every fault type on found nothing new (docs/progress/phase-6-M5.md).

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
- **Fix (uncommitted):** `gc::Gc::run` protects every manifest from `min(retained_from, held_from)` up, where `held_from` is the newest manifest version already older than the grace period (docs/design.md §10.2). An SST dropped by manifest `u` therefore survives until `u` is older than the grace period. CLAUDE.md §4.9 now states this. Pinned by `gc_keeps_objects_a_reader_on_an_old_manifest_needs_within_grace` and by the property test `gc_never_loses_data_or_breaks_a_reader_within_grace`. With the `held_from` bound removed, the property test fails in 3 of 3 runs.
- **Invariant:** GC never deletes an object referenced by a manifest a live reader holds, under any clock skew (CLAUDE.md §6.4, structure checker).

### B-12. A slow flush or compaction commit could reference an SST GC had already deleted as an orphan

- **Found by:** design review while implementing GC (M3d), before GC code existed. No seed.
- **Symptom (reproduced by a test once GC existed):** a flush uploads its SST and its manifest commit stalls (an ambiguous result retried later, or a long pause). Meanwhile the SST grows older than the grace period, unreferenced, so GC deletes it as a crash orphan. Then the commit lands: the newest manifest references a missing SST, reads of it fail, and once `replay_after_wal_id` moves past the WAL objects that held the data, those writes are lost. The same applies to compaction outputs.
- **Root cause:** "older than the grace period and unreferenced" can't tell a crash orphan from an upload whose commit is still coming. CLAUDE.md §4.9 assumed the grace period covers it, but nothing bounded how late a commit could land.
- **Fix (uncommitted):** two parts (docs/design.md §10.4):
  - writer and compactor commit new SSTs only within `commit_deadline` (default 5 min) of starting their upload, checked on every commit attempt; past it, the flush re-uploads and the compaction re-plans;
  - GC commits a fencing copy of the newest manifest before deleting any SST, so a commit whose deadline check came before the fence must rebase and check again.

  The proof needs no bound on pauses, only that process clocks don't run more than 2× slow.
- **Tests:** `a_late_flush_commit_never_references_an_sst_gc_deleted`, `a_flush_retry_past_its_deadline_uploads_a_new_sst`, `a_compaction_retry_past_its_deadline_is_replanned`, `gc_skips_sst_deletion_when_the_manifest_moves_during_the_run`.
- **Invariant:** every SST the newest manifest references exists (structure checker, CLAUDE.md §6.4); no lost acknowledged writes.

### B-13. Deleting old manifests let a stale commit "succeed" by re-creating a deleted version

- **Found by:** design review while implementing GC (M3d). No seed.
- **Symptom:** a writer reads its base manifest `v`, pauses, and commits `v + 1` with a create-only PUT. If GC has deleted `v + 1` meanwhile (newer versions exist), the create **succeeds**. The writer believes its flush is committed, though readers take the highest version and never see it. Its next commit rebases onto the real newest manifest without that SST, and WAL GC later deletes the WAL objects holding those writes: lost acknowledged writes. A compactor would likewise report a job as committed that never was.
- **Root cause:** create-only PUT at `base + 1` is a compare-and-swap only while every version up to the newest still exists. GC breaks that premise.
- **Fix (uncommitted):** after a successful create of `base + 1`, `manifest::commit` HEADs `base`. If `base` is gone, the create was a revival, and the commit rebases. GC deletes manifests only in ascending order and only below a version older than the grace period, so "base present" exactly means "not a revival" (proof in docs/design.md §10.3). The cost is one HEAD per commit.
- **Test:** `a_commit_on_a_base_gc_deleted_rebases_instead_of_reviving_an_old_version`.
- **Invariant:** no lost acknowledged writes; each manifest version is committed once (fencing checker, CLAUDE.md §6.4).


---

## Found by the simulator: engine bugs

### B-14. Reads on the writer returned writes that weren't durable yet, and could later vanish

- **Found by:** the simulator (M4), in the first 300-seed sweep. Seed `0x89`, swarm config from `Config::from_seed(0x89)`: ambiguous results and latency on, a writer takeover with a 6.2 s pause. It reproduces today with the fix reverted as seed `0x2ce`, one of 12 failing seeds in 10 000.
- **Symptom:** client `c1` puts `k04 = c1-18` on writer#1. writer#1 is fenced before the WAL batch lands, and the put fails with `Fenced`. A `get(k04)` on writer#1 *in between* returned `c1-18`. After recovery, `k04` reads its older value. A value that a reader saw vanished: the model's "an observed maybe write must not vanish" rule (CLAUDE.md §6.4).
- **Root cause:** `Db::get` and `Db::scan` read the memtables at `MAX_SEQ`, which includes records whose WAL batch wasn't confirmed. The docstring called this read-your-writes, but read-your-writes only needs a write to be visible after `put` returns `Ok`, and by then it is durable.
- **Fix (uncommitted):** reads use a durable snapshot, `max(highest seq in a confirmed WAL batch, flushed_seq)` (docs/design.md §6.4). `WalWriter::durable_batch` and `Ticket::batch` expose the batch numbers; the `Db` tracks `(batch, max seq)` for unconfirmed batches. The old test `reads_see_unacked_writes_on_the_writer` asserted the bug and was replaced.
- **Tests:** `reads_see_a_write_only_once_it_is_durable`, `a_fenced_writers_lost_write_is_never_visible`, `records_in_a_committed_sst_are_visible_before_their_wal_confirms` (crates/engine/tests/recovery.rs); seeds `0x89` and `0x2ce`.
- **Invariant:** the model's read rule (an observed write is effectively acknowledged).

### B-15. A writer paused between its epoch bump and its WAL fence could own the WAL behind a newer writer

- **Found by:** the simulator (M4), seed `0x1c4f`, after B-14 was fixed. Swarm config from `Config::from_seed(0x1c4f)`: a `TakeoverWriter` 0.58 s into the run, while writer#1 was still opening (pause 2.97 s), and large forward clock jumps.
- **Symptom:**
  1. writer#1 committed epoch 1 and was paused before listing the WAL.
  2. writer#4 opened completely (epoch 2, fence 1) and acknowledged writes.
  3. writer#1 resumed, fenced the WAL at id 4, and finished opening.
  4. writer#4's next WAL PUT failed (`Fenced`). writer#1, now owning the WAL, acknowledged writes (`k03 = c1-39`), but it could never flush: every manifest commit failed with `EpochFenced`.
  5. A read on writer#4, the writer with the newest epoch, returned `None` for `k03` after the acknowledgement.
- **Root cause:** `Db::open` is two requests: an epoch CAS, then the WAL fence. docs/design.md §6.1 argued that a *crash* between them is harmless, but missed a *pause*. The two fences (epoch and WAL) could end up owned by different writers.
- **Fix (uncommitted):** step 2b of `Db::open`. After claiming the fence, re-read the newest manifest, and give up with `EpochFenced` unless its `writer_epoch` is ours (proof in docs/design.md §6.1). The newer writer is still WAL-fenced by the stale writer's fence, which costs liveness: it stops and is restarted. The simulator's writer process models that supervisor restart (`writer_life`).
- **Tests:** `a_writer_paused_between_epoch_bump_and_wal_fence_gives_up` in crates/engine/tests/recovery.rs (fails with the fix reverted) and the simulator scenario of the same name (fails with the fix reverted). Seed `0x1c4f` is kept, but with the supervisor restart in place it no longer fails without the fix, so the scenario is the real regression test.
- **Invariant:** the model's read rule on the newest-epoch writer.

## Simulator bugs

Bugs in the simulator itself, found while bringing it up (M4). None was "fixed" by weakening a check (CLAUDE.md §7.3): each made the simulator model something wrongly, and the fix makes it model it correctly. Their seeds are kept in `tests/regression_seeds.txt`.

### S-1. A writer that finished opening late was treated as the current writer

- **Seed:** `0x6a`.
- **Symptom:** a scan on writer#1 missed an acknowledged write.
- **Cause:** writer#1 was paused by a takeover while its open was completing. When it resumed, the simulator's client router made it "the writer", although writers with epochs 2 and 3 had opened since, and checked its stale reads for linearizability.
- **Fix:** clients are routed to the newest-epoch writer. A writer's reads are checked fully only if no newer writer epoch had been committed when the read returned (docs/design.md §11.5). This is the precise version of the rule, not a weaker one: a superseded writer can't know it until its next write fails.

### S-2. Zombie processes kept running through the final check

- **Seed:** `0x2d3`.
- **Symptom:** "a fresh replica disagrees with the writer after a full flush".
- **Cause:** the heal step stopped only the most recent zombie. An older zombie writer kept retrying commits (and taking the final writer's attention), and the final writer's flush could return `AlreadyRunning` against its own background flush.
- **Fix:** the heal step stops every process, and the final flush loops until `Nothing`.

### S-3. A failed open was never retried

- **Seed:** `0x89` (the same run that showed B-14).
- **Symptom:** a takeover writer's `Db::open` failed on an ambiguous PUT after it had fenced the WAL, and nothing restarted it. The run carried on with no working writer, so liveness was never tested.
- **Fix:** writer, compactor and replica opens are retried every 500 ms, as a supervisor would.

### S-4. A retried PUT was counted as a second creation

- **Seed:** `0x41be`, found in a 20 000-seed sweep after the revival checker was added.
- **Symptom:** the revival checker reported that the writer "believes it committed version 7, which it re-created after a newer version existed".
- **Cause:** the writer's create of version 7 really landed, with its response lost, and the compactor built version 8 on top of it. The writer's retry was then "request lost". `NetStore` decided whether a PUT applied by comparing the stored bytes, and found the first attempt's bytes. So the retry counted as a second creation after version 8.
- **Fix:** a PUT counts as applied only if the bytes weren't already there before it. Write tokens make the bytes unique per write.

## Found by CI

### B-16. `LocalFs` GET could pair one version's data with the next version's ETag

- **Found by:** CI, on GitHub's Linux runner (run 49482607092, 2026-12-15): `local_fs::tests::if_match_counter_on_real_threads_loses_no_increments` ended at 199 instead of 200. It had passed on every earlier run, on macOS and in CI. No seed applies: it is a real-thread race in the dev store, outside the simulator (CLAUDE.md §6.1).
- **Symptom:** four threads each increment a counter 50 times with GET → `If-Match` PUT → retry on 412. One increment was lost.
- **Root cause:** `LocalFs::get` read the object's bytes by path, then called `meta_of(path)`, which opened and read the file *again* to compute the ETag (and `stat`ed it for `LastModified`). An `If-Match` or overwrite that renamed a new version into place between the two reads made GET return version n's data with version n+1's ETag. The thread then wrote n+1 with `If-Match` on n+1's ETag, which matched, and silently replaced the other thread's n+1. `head` and `list` had the same two-step read for `LastModified`.
- **Impact:** limited to `LocalFs`, the development store. `S3Store` gets the body and ETag from one response. The engine never issues `If-Match`, and its only ETag use (the GC's manifest cache) is on manifests, which are never overwritten. The store contract (docs/design.md §3) was still violated: a GET must describe the bytes it returns.
- **Fix (uncommitted):** `LocalFs::read_object` opens the file once and takes the bytes, ETag, size and `LastModified` from that one open file. Writers only ever rename a new file over the old one, so an open file is one immutable version. `get`, `head` and `list` all use it.
- **Test:** `get_returns_the_etag_of_the_bytes_it_returns_under_overwrites` (crates/storage/src/local_fs.rs): one thread overwrites a key 500 times with varying contents while three threads GET it and check that the ETag and size match the returned bytes. With the fix reverted it failed 3 runs out of 3; with the fix it passes.
- **Invariant:** the store contract's read consistency, caught through the `If-Match` lost-update test.
