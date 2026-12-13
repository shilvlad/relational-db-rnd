# EXP-002 v3: per-row adaptive checkpoint interval

Research hypothesis: adaptive checkpoints preserve bounded undo replay while avoiding unnecessary copies on cold rows. Compare full, undo, fixed K=8/32/128 and adaptive on identical seeded operation traces.

Policy (first candidate, not an optimal controller): start each row at Kmax=128; after a historical read replays >16 deltas, halve that row's interval down to 8. After 128 updates to that row without an expensive read, double interval up to Kmax. Changes affect future checkpoints only; prior wide intervals cannot be retroactively shortened. Global hard replay bound remains Kmax, not current local K. The quiet counter counts row updates, not wall time. This is a heuristic based on replay work, not a p99 controller or memory budget.

New hot_shift_ops changes the hot key every specified number of operations (0 means stationary). Long-snapshot tests include 100000-operation holds. New metrics: checkpoint creations, interval shrinks/grows, max observed replay (hybrid/adaptive only), GC pause p99 and process high-water RSS (Linux KiB; includes traces, containers, allocator, samples, validation, not just versions). Logical byte counts still exclude metadata and allocator overhead. Compare RSS only within matched cases. No timing claims from sanitizer runs. GC p99 with few samples is not robust. Adaptive and fixed hybrid share the same instrumented layout; policy metadata and instrumentation may add overhead relative to earlier versions.

```sh
python3 experiments/exp002/v3/run.py --columns 8,32 --keys 1024 --ops 200000 --write-pct 80 --old-read-pct 50 --hold-ops 10000,100000 --hot-pct 50 --hot-shift-ops 0,20000 --checkpoint-intervals 8,32,128 --trials 3 --out results/exp002-v3
```

All configurations compare snapshot/final checksums, final GC, independent snapshot oracle and replay bound. Explicit tests force interval shrink and subsequent growth. Moving-hot workload is phase-based, not a claim of realistic database traffic. Still single-threaded, one-column updates, no WAL or disk I/O, one pinned snapshot. Timing on CI is exploratory. Reject this policy if it fails to improve the latency/memory/throughput tradeoff against fixed K; consider read-triggered historical checkpoint materialization or a simpler fixed policy instead.
