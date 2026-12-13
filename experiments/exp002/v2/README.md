# EXP-002 v2 — bounded undo replay

V1 remains unchanged. V2 compares full, undo and hybrid with checkpoint intervals 8, 32, 128 updates per row. A checkpoint is a timestamped full after-image; on historical read binary-search the first checkpoint at or after the requested snapshot (or use current row), binary-search the delta deque for its base timestamp, reverse only intervening changes. This bounds replay to at most K deltas for a fixed interval K, plus logarithmic searches. GC discards deltas and checkpoints at or before the safe horizon. The invariant is checked for every historical read, with independent snapshot oracle tests covering K=1,3,128 and matched checksums across all configurations.

Logical history cost per one-field update averaged over a complete checkpoint interval: 24 + (8 + 8*N)/K bytes (64-bit ABI). This excludes container/allocator overhead, current row writes, indexes, disk I/O. Both baselines are re-run in the same matrix. Timing includes GC and checksumming, but sampled latency excludes GC; no concurrent transactions, durability, RSS or actual write amplification claims. Pilot timings on hosted CI are exploratory and not sufficient for architecture selection. Sample counts are reported; small p99 samples should not be overinterpreted.

Run:
```sh
python3 experiments/exp002/v2/run.py --columns 8,32 --keys 1024 --ops 200000 --write-pct 20,80 --hold-ops 0,10000 --hot-pct 0,50 --checkpoint-intervals 8,32,128 --trials 3 --out results/exp002-v2
```

A fixed interval is an experimental control, not an adaptive policy. Next: choose interval using measured old-read demand and memory budget, include checkpoint metadata/RSS, concurrent snapshots, multi-field updates, and GC pauses. Do not equate this prototype with PostgreSQL or InnoDB. 
