# Benchmarks

Methodology and results (CLAUDE.md §7.9, M6). Every result records its hardware, config, and before/after numbers.

No benchmarks yet: the YCSB driver (`cargo ycsb`) lands in M6. Planned measurements:

- p50 / p99 latency vs. cache hit rate
- throughput
- **cost per million ops** vs. an EBS-backed baseline
