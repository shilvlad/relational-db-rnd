# MVP-03 — partition advisor and ordered concat

Ten iterations: deterministic workloads; exact contiguous minimax advisor; guardrails and exhaustive small-model tests; disjoint training/holdout; durable native replay; optional concat; differential and concurrent snapshot tests; pinned-snapshot GC matrix; build/CI integration; evidence and decisions.

## Run

```bash
python3 -m unittest discover -s benchmarks/partition -p 'test_*.py' -v
cmake -S kernel -B build/kernel -DCMAKE_BUILD_TYPE=Release
cmake --build build/kernel -j
ctest --test-dir build/kernel --output-on-failure -R kernel-concat
root=$(mktemp -d)
build/kernel/rdb-partition-range-probe "$root"
rm -rf "$root"
python3 benchmarks/partition/run.py --binary build/kernel/rdb-partition-native --out results/partition --pairs 512 --span 128 --ops 64 --trials 2
```

All test databases are disposable. Default settings and WAL/SI unchanged. For explicit range layout, --range-merge concat traverses only relevant ordered partitions one at a time and merges private writes under each shard latch. Snapshot registration preserves versions across latch releases. ASC/DESC and global LIMIT; hash layout falls back to heap. No actor execution, online resharding, or automatic changes. Advisor operates on synthetic integer pair IDs and models point=1, write extra=4 and output pair=1; not measured CPU/I/O costs. It recommends bytewise split boundaries with exact minimax modeled maximum, uses disjoint seeds and a movement/gain gate (10% gain, <=35% movement). Movement counts pair-to-shard assignment changes, not physical byte migration; it may reject the optimum and does not search for a smaller acceptable change. Oracle plan uses held-out trace retrospectively and is never deployed. Range fanout is modeled from full logical bounds, not actual pages. Single hot pair cannot be split by this advisor. Do not apply synthetic k: boundaries to actual SQL internal keys.

## Independent local evidence

GCC 14.2 C++20 -O3 -DNDEBUG -pthread -Wall -Wextra -Werror; Linux shared environment, cgroup 4 CPUs / 4 GiB; 512 pairs (1024 rows), 8 clients, 8 shards, 64 operations/client, 2 trials, range span 128 pairs / LIMIT 32 pairs. Native API only, durable WAL preserved. 120 runs, 61,440 attempts, 52,693 commits, 8,747 conflicts. Every trace digest, pair snapshot, range order, committed delta and reopen oracle passed. Six Python tests, including 1,080 small brute-force optimum comparisons. Native range probe passed 30,720 comparisons, binary split keys, private changes, pinned snapshots, concurrent writes/GC and reopen. Full SQL regression, sanitizers and GitHub CI not established locally.

Exact tested Git blobs (verified against branch):
- engine.cpp 0af0b42a417618d86c9645573b9d612f87a6e206
- engine.hpp 7f1896f1bf2fe6afa9134217ff2800607c8f1d1e
- native.cpp af89ed913c2ccb7c9a5cc2701d4110f061adf430
- range_probe.cpp e20d419d9771a527531581ade994076ff4bada1d
- workload.py 3a7f183b20294b90c43a9387a3ec8af8430a07bc
- advisor.py 8abe3c61b95cedadedcf56f12b85f49cfac43047
- test_advisor.py 674ceb758050dfcaeff12470b8d542f89c6d3593
- evaluate.py c1e90629c8601c317c945fd2b40ff8d2fd3db52d
- run.py ac3c3697b6fd008b5eeaf29da8e44bcae2f94ed8

Median held-out modeled max/mean imbalance (four cases per workload, two seeds and write mixes):
| Workload | Balanced | Trained | Guarded | Retrospective oracle |
|---|---:|---:|---:|---:|
| uniform | 1.636 | 1.287 | 1.535 | 1.009 |
| cluster | 3.542 | 1.275 | 3.542 | 1.021 |
| moving | 7.191 | 7.814 | 7.191 | 1.057 |
| singleton | 4.503 | 2.083 | 4.503 | 1.931 |

Only 2 of 16 layout training recommendations passed the guardrails (uniform). Trained heap vs balanced heap median TPS ratio 1.094, 6/8 wins. Concat vs heap on identical balanced cuts median ratio .918, 3/8 wins; on trained cuts .854, 1/8 wins. Uniform 20% write balanced concat 34116 TPS vs heap 26001; clustered 20% write 16221 vs 24020. No default change. The short pilot does not establish a performance advantage; use dedicated hardware and sustained trace. Hot singleton at 80% writes had ~56–58% conflicts; partition boundaries cannot resolve logical write contention.

Pinned uniform 80% writes, balanced concat: full/dirty/budget median GC visits 86016/21244/5646, pending keys 559 in each, TPS 9350/10458/6160. Pending is last completed sweep count, not exact live memory or version count. Without held snapshot full/dirty/budget visits 91648/2183/2155, TPS 7493/5661/6199. Dirty GC reduces work but no universal TPS gain; bounded GC is not a memory cap and can retain backlog. Counters are approximate asynchronous samples. Future: long-running GC stress with measured retained bytes and release/drain, separate true hot-key concurrency and checkpoint experiments. No hardware failure claims.
