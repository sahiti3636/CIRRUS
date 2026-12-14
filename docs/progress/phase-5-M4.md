# Phase 5: M4, the deterministic simulator

## Summary

`cirrus-sim` is built and `cargo sim` works (`--seed`, `--trace`, `--shrink`, `--check-determinism`, `--seeds N --start S --jobs J`, `--regression`). One seed drives everything:
- a single-threaded executor with a virtual clock and seeded task order;
- skewed per-process clocks and a separate store clock;
- one writer, zombie writers, a compactor+GC process, 1–2 replicas and 2–4 clients;
- swarm-chosen store, network, disk and process faults;
- a register model with "maybe" writes, and nine checkers.

Bringing it up found **two real engine bugs**, both now fixed with tests:
- **B-14:** writer reads returned non-durable writes that could later vanish.
- **B-15:** a writer paused between its epoch bump and WAL fence could own the WAL behind a newer writer's back.

It also found four bugs in the simulator itself (S-1…S-4, all in docs/bugs.md).

Negative controls show the checkers catch six re-introduced protocol bugs: four through the random sweep and two through scripted scenarios. The 10 000-seed sweep, the regression seeds and the determinism check pass. M4 is ticked.

## Done

| Requirement | How it's met | Evidence |
|---|---|---|
| Executor: single-threaded, virtual clock, seeded order | `executor.rs`: tasks tagged by process; random choice among ready tasks; time jumps to the next timer; kill = crash, pause = zombie | `time_jumps_to_the_next_timer_and_order_follows_the_seed`, `killing_a_process_drops_its_tasks_and_pausing_stops_polling` |
| Clocks: per-process with skew and jumps; separate store clock | `clock.rs`: `SkewedClock` (±1 day or ±5 s, forward jumps ≤ 1 h, backward ≤ 1 s); `StoreClock` (≤ 1 h ahead) sets `LastModified` | design.md §11.2; scenario `gc_under_heavy_clock_skew_deletes_only_garbage` |
| Processes, crash at any await, restart; only the store and disk caches survive | `sim.rs`: writer (`writer_life`), takeover zombies, compactor+GC, replicas, clients whose ops run inside the target process; crash drops tasks and crashes the `SimDisk` | design.md §11.3 |
| Store faults: heavy-tailed latency, 503, ambiguous both ways, 409, slow LISTs | `net.rs` (Pareto latency, LIST factor, scripted delay rules) over `SimObjectStore` faults | design.md §11.4 |
| Disk faults: torn writes, bit flips, fsync no-op, ENOSPC, read errors | `SimDisk::set_faults` per seed | design.md §11.4 |
| Process faults: crash/restart, long pauses, skew | events `CrashWriter`, `TakeoverWriter{pause}`, `CrashCompactor`, `TakeoverCompactor`, `CrashReplica`, `ClockJump` | design.md §11.4 |
| Model with maybe-writes; observed outcomes stay | `model.rs`: effective ack = ack or first observation; real-time **and observation** order | 5 unit tests; the observation-order test drove the strengthening of the model |
| Checkers | model read rule, scan shape, replica monotonic, fencing per (role, epoch), revival, GC-at-delete, structure, liveness, final recovery + fresh-replica comparison | design.md §11.5; negative controls below |
| `--check-determinism` (logging on vs off) | trace hash (FNV-1a) of every event; run with the trace printed (or kept in memory), then without | `seed 0xdeadbeef deterministic: 1556 trace events…`; caught a real leak (the traced config included the logging flag) |
| On failure: seed, fault config, compact trace; shrinking | `report` prints the seed, full config, workload, stats, violations and the last 80 trace lines; `--shrink` | demonstrated: B-14 mutant, seed `0x2ce`, workload 77 → 17 (2 events, 15 ops) in 0.45 s, same violation |
| CLI | `crates/cli/src/bin/cirrus-sim.rs`; `sweep.rs` runs children `cirrus-sim --worker START COUNT` (the only exempt module) | |
| Required scenarios | `crates/sim/tests/scenarios.rs`: zombie wins WAL id n+1; ambiguous flush commit → compaction → retry; ambiguous compactor commit; GC under heavy skew; B-15; fence floor; determinism. **B-8** can't happen in this executor (no `.await` in its window, CLAUDE.md §6.1); it stays covered by the Phase 1 real-thread test | 7 scenario tests pass, each asserting its interleaving from the trace |
| Docs | design.md §6.1 (step 2b), §6.4 (durable snapshot), §11 (simulator); bugs.md B-14, B-15, S-1…S-4; CLAUDE.md §0, §7.8, §9 | |

## Design decisions

- **Which writer's reads must be linearizable.** A read on a writer gets the full model check only if no newer writer epoch had been committed when it returned. A superseded writer can't know until its next write fails (there are no leases). Zombie and replica reads are checked for phantoms (and replicas for monotonic versions).
- **Supervisor restarts.** Failed opens are retried every 500 ms, and a fenced writer that is still the newest one clients know reopens, as a process supervisor would. Without this, a single stale opener (B-15's liveness cost) would leave the run without a writer, and liveness would go untested.
- **Simulator timings.** Grace period 10 s, commit deadline 4 s, process clock backward jumps ≤ 1 s: the documented precondition of B-12's proof (design.md §11.2).
- **Engine change for B-14** (reads see only durable writes). This is a visible semantic change: an in-flight write is no longer visible to concurrent readers until its WAL object is confirmed. Acknowledged writes are visible immediately, which is all CLAUDE.md §6.4's read-your-writes requires.
- **Engine change for B-15.** `Db::open` costs one more LIST + GET.

## Bugs found

| Id | What | Found by |
|---|---|---|
| B-14 | Dirty reads on the writer (an observed write could vanish) | seed `0x89` |
| B-15 | Stale opener fences the WAL behind a newer writer | seed `0x1c4f` |
| S-1 | Simulator treated a late-opening writer as current | seed `0x6a` |
| S-2 | Zombies kept running through the final check | seed `0x2d3` |
| S-3 | Failed opens were never retried | seed `0x89` |
| S-4 | A retried PUT counted as a second creation (revival-checker false positive) | seed `0x41be` |

Each has a full entry in docs/bugs.md and a line in `tests/regression_seeds.txt`.

## Do the checkers bite? (negative controls)

Each bug was re-introduced into the engine, alone; then a 10 000-seed sweep, and the scenarios, were run. Every file was restored afterwards (checked with grep):

| Re-introduced | Sweep (10 000 seeds) | Scenario |
|---|---|---|
| B-14 dirty reads | 12 fail | — |
| B-11 GC floor | 22 fail | — |
| GC deletes fencing WALs | 9 370 fail | — |
| B-13 no base HEAD | 11 fail (needed the new revival checker; 0 before it) | — |
| B-15 no epoch re-check | 0 | `a_writer_paused_…` fails |
| fence without the `replay_after` floor | 0 | `a_writer_restarted_…` fails |

## Mutation testing

`cargo mutants --jobs 1 -p cirrus-engine -f crates/engine/src/db.rs -f crates/engine/src/wal.rs --re 'snapshot|Db::open|durable_batch|Ticket::batch|Db::get|Db::scan|Db::write'`, the engine code this phase changed:
- **37 mutants: 35 caught, 1 unviable, 1 missed.**
- The miss is **equivalent**: `match guard *batch == ticket.batch() → false` in `Db::write` pushes one `(batch, seq)` entry per write instead of extending the last entry of the same batch. `State::snapshot` pops every entry `≤ durable_batch` either way, so no read can differ; only memory use does.

The simulator crate itself isn't mutation-tested; the negative controls above test its checkers against real bugs instead.

## Full check

| Step | Result |
|---|---|
| `cargo fmt --check` | pass |
| `cargo clippy --workspace --all-targets -- -D warnings` | pass |
| s3 clippy (`-p cirrus-storage -p cirrus-cli --features …/s3`) | pass |
| `cargo nextest run --workspace` | **373 passed** |
| `PROPTEST_CASES=10000 cargo nextest run --workspace --release` | 373 passed |
| `cargo sim --regression` | 9 seeds, 0 failed, all deterministic |
| `cargo sim --seeds 10000` | 10 000 ran, 0 failed (4.5 s, 11 jobs) |
| MinIO: `CIRRUS_TEST_S3_ENDPOINT=… cargo nextest run -p cirrus-storage --features s3 --run-ignored only` | 18 passed |
| `cargo nextest run -p cirrus-storage --features s3` | 86 passed, 18 skipped |
| `cargo nextest run -p cirrus-cli --features s3 --run-ignored only` (live) | 2 passed |

MinIO was started with `scripts/s3-test-server.sh` (`--binary` auto mode), stopped with TaskStop, and `pgrep -fl "minio server"` found nothing afterwards.

## Not done / Needs owner action

- Nothing blocking.
- Seed `0x9` in the regression file failed in the first sweep (a final replica disagreement) and passes since the simulator fixes S-1…S-3. Its exact cause wasn't isolated, and the file says so.

## Files changed

- New: `crates/sim/src/{executor,clock,net,model,sim,sweep}.rs`, `crates/sim/tests/scenarios.rs`
- Changed: `crates/sim/{Cargo.toml,src/lib.rs}`, `crates/cli/src/bin/cirrus-sim.rs` (the stub replaced)
- Engine:
  - B-14: `crates/engine/src/db.rs`, `wal.rs`, `read.rs`, `replica.rs`
  - B-15: `crates/engine/src/db.rs`
  - tests: `crates/engine/tests/recovery.rs`
- `tests/regression_seeds.txt`, `docs/design.md`, `docs/bugs.md`, `CLAUDE.md`, `Cargo.lock`

## Suggested commit (do NOT run)

```
git add crates/sim crates/cli/src/bin/cirrus-sim.rs crates/engine/src/{db,wal,read,replica}.rs \
        crates/engine/tests/recovery.rs tests/regression_seeds.txt docs/design.md docs/bugs.md \
        docs/progress/phase-5-M4.md Cargo.lock
git commit -m "M4: deterministic simulator; fix dirty reads (B-14) and stale-opener WAL fence (B-15)"
```
