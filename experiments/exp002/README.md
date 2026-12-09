# EXP-002: full-row MVCC vs field-level undo

Research question: when does keeping the current row separately and logging the old field reduce version footprint enough to justify snapshot reconstruction?

## Models

Both models: single thread, monotonically increasing commit timestamp, fixed width rows (8 or 32 uint64 columns), one-column updates, reads return the entire row at a committed snapshot. No inserts/deletes, indexes, WAL, transactions spanning rows, or concurrent readers/writers. Full uses a per-key deque of timestamped full versions, binary search for historical reads. Undo stores a current row and a per-key deque of timestamped old field values, reconstructs historical rows backwards. Both GC implementations scan all keys at equal intervals and keep every version needed by the oldest retained snapshot. A single periodically refreshed pinned snapshot is used in the benchmark; oracle tests exercise multiple readable timestamps and GC boundaries. Latest reads use the current commit timestamp. Hot percentage targets key 0. No claim that this models PostgreSQL heap, InnoDB undo, physical pages or their performance.

## Execute

```sh
python3 experiments/exp002/run.py --columns 8,32 --keys 1024 --ops 200000 --write-pct 20,80 --hold-ops 0,10000 --hot-pct 0,50 --trials 3 --out results/exp002-pilot
```

For longer snapshot stress isolate a smaller matrix, e.g. --hold-ops 100000 --hot-pct 50 --ops 200000 --write-pct 80 --columns 32. Long undo chains can dominate runtime. Use fresh output directories. Sanitizer check: add --sanitize to a small matrix. Never compare sanitized timing with release builds.

## Metrics and limitations

- raw.csv, summary.csv, environment.json: same seeded traces for both engines, randomized run order, per-case medians/ranges, source hashes and host metadata.
- Every run includes exact operation accounting, matched snapshot and final-state checksums across representations, and a final GC retention assertion. The self-test compares every retained snapshot against an independent copy-based oracle. This is not a concurrency or crash-recovery proof.
- Logical version bytes: sizeof(timestamp + full row) vs sizeof(undo record) including field index and old value; current row + timestamp in both. On 64-bit targets this is 72 or 264 B per full version vs 24 B per undo record. The current row's update writes are not included in appended_version_bytes; no disk I/O or write amplification measurement. Deque overhead, allocator fragmentation, trace data, index memory and RSS are excluded. Both representations reclaim logical history, not necessarily process memory. Measure RSS and physical write amplification separately.
- Timing excludes trace construction and final validation, includes periodic GC and checksumming returned row values. Latest/snapshot/update p99 are sampled separately and exclude GC pauses; throughput includes GC. No warmup, no concurrent access, fixed-operation rather than steady-state run, short CI pilot timing is noisy. Do not claim a SQL TPS or a hardware performance ranking from CI.
- Rejection criterion: if undo history reconstruction dominates target snapshot SLO, investigate sparse full checkpoints or adaptive version representations. Next compare against delta chains with checkpoints, page-level allocation, multi-column updates, indexes and concurrent snapshots, then durability.

Hypothesis status: inconclusive until representative workload measurements. Logical footprint reduction is an analytical consequence of the chosen representation, not a novel database invention.
