# Phase 6: M5, large seed sweeps and CI

## Summary

The simulator ran **1 000 000 seeds (0 … 999 999) with every fault type enabled: 0 failures**. The 100 000-seed sweep the plan asks for first is the prefix of that run. Bugs found while scaling the sweeps up (from 10 000 to 20 000, 50 000, then 1M seeds) are logged in docs/bugs.md, and each one's seed is in `tests/regression_seeds.txt`. The CI workflow is written in `.github/workflows/ci.yml`, but nobody has pushed or enabled it (**Needs owner action**).

## Done

| Requirement | How it's met | Evidence |
|---|---|---|
| 100k, then 1M seeds | `cargo sim --seeds 1000000 --jobs 10 --chunk 500` | **1 000 000 ran, 0 failed, 0 crashed chunks, 361.7 s** wall time |
| Fix and log every failure, and add its seed to the regression file | Every failure from the growing sweeps was root-caused (docs/bugs.md B-14, B-15, S-1…S-4). Seeds `0x89, 0x2ce, 0x1c4f, 0x221, 0x91, 0x6a, 0x2d3, 0x9, 0x41be` are in the regression file | `cargo sim --regression`: 9 seeds, 0 failed, all deterministic |
| Regression seeds in CI | `ci.yml` job `simulator`: `cargo sim --regression` (also checks determinism), a 10k sweep, and 8 determinism checks on fresh seeds per run | file written; not run on GitHub |
| A deeper CI run | `ci.yml` job `deep` (weekly cron and manual dispatch): `PROPTEST_CASES=10000` in release mode, plus 1M new seeds starting at `week × 10⁶`, so every week covers seeds no earlier run has | file written; not run |
| Report | this file | |

### What the sweep covered

Every seed chooses its own fault mix (swarm testing; docs/design.md §11.4). Across the sweep, all of these types are on in some seeds:
- **Store:** 503, 409 `Conflict` on conditional PUTs, ambiguous-not-applied, and ambiguous-applied (the PUT timed out after it took effect).
- **Network:** heavy-tailed (Pareto) latency, and slow LISTs.
- **Disk cache:** torn writes, fsync that does nothing, ENOSPC, bit flips, read errors.
- **Process:**
  - writer crash and restart;
  - writer takeover, where the old writer becomes a zombie and pauses for up to 12 s;
  - compactor crash and takeover;
  - replica crash and restart;
  - process clock skew of up to ±1 day, plus forward and backward clock jumps;
  - a store clock up to 1 h ahead.

Checkers (docs/design.md §11.5):
- the model read rule (no lost acknowledged writes, no phantoms);
- read-your-writes on the current writer;
- replica versions are monotonic;
- scan shape;
- one committer per (role, epoch);
- no manifest revival;
- GC never deletes a referenced object, checked at the moment of the delete;
- manifest structure;
- liveness;
- final recovery, compared against a fresh replica.

The negative controls in docs/design.md §11.9 show that these checkers catch re-introduced protocol bugs.

### Runtime and hardware

| | |
|---|---|
| Machine | Apple M3 Pro, 11 cores, 18 GB RAM |
| OS | macOS 15.7.5 (Darwin 24.6.0) |
| Toolchain | rustc 1.85.0 (`rust-toolchain.toml`), release build |
| Command | `cargo sim --seeds 1000000 --jobs 10 --chunk 500` |
| Wall time | 361.7 s (≈ 2 760 seeds/s; each seed simulates a few virtual minutes of a full cluster) |

The sweep runs single-threaded simulations in parallel **processes**: `sweep.rs` starts `cirrus-sim --worker START COUNT` children, one chunk at a time. A crashing chunk is reported and the sweep goes on.

## Design decisions

- **Seed blocks in CI.** (Update, 2026-12-15: the weekly schedule was removed after 2M seeds had passed; the deep job now runs only when started by hand.) The weekly deep job sweeps `[week·10⁶, (week+1)·10⁶)`, so CI never repeats a block it has already run, and any failure can be reproduced with `cargo sim --seed S`. The per-push job runs the fixed 10k block plus the regression file: a cheap, stable gate.
- **No live MinIO in CI.** The 18 live S3 contract cases need the pinned MinIO, and upstream binaries and images are gone (CLAUDE.md §0). CI runs only the mocked-HTTP adapter tests. Enabling the live suite would need a hosted copy of the pinned binary (owner decision).

## Bugs found

| Id | Found by | Kind |
|---|---|---|
| B-14 | seed `0x89` | engine: dirty reads on the writer |
| B-15 | seed `0x1c4f` | engine: a stale opener fences the WAL |
| S-1 … S-3 | seeds `0x6a`, `0x2d3`, `0x89` | simulator harness |
| S-4 | seed `0x41be` (the 20k sweep) | simulator: a revival-checker false positive |

After those fixes, the 20k, 50k and 1M sweeps found nothing new. Full entries are in docs/bugs.md.

## Mutation testing

There were no core logic changes in this phase. Phase 5 has the mutation results for the code involved.

## Full check

See docs/progress/final-audit.md. The final full check ran on the finished tree.

## Not done / Needs owner action

- ~~Enable CI~~ **Done (2026-12-14).** The owner pushed the workflow. The first push run and a manually triggered run (run 49349044092) both passed all jobs. The `deep` job swept **1 000 000 new seeds, 2 971 000 000 … 2 971 999 999: 0 failed, 870.5 s**, and ran all 384 tests with `PROPTEST_CASES=10000`. The whole job took 17 min, well inside its 180-minute limit, so no sharding is needed.
- `actions/checkout` moved from v4 (Node 20, deprecated on GitHub runners) to v7 (Node 24).
- Pinning the actions to commit SHAs is optional. The file uses major-version tags.

## Files changed

- New: `.github/workflows/ci.yml`, `docs/progress/phase-6-M5.md`
- Changed: `CLAUDE.md` (§0, §9 M5)

## Suggested commit (do NOT run)

```
git add .github/workflows/ci.yml docs/progress/phase-6-M5.md
git commit -m "M5: 1M-seed sweep (0 failures); CI workflow"
```
