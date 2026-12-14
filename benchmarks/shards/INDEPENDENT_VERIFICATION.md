# Independent native verification — MVP-03

GitHub Actions for #41 reported failures without step metadata; log downloads returned 404 BlobNotFound. Do not treat this as proof of infrastructure failure. The exact native source blobs were transferred into an isolated Linux environment and compared with git hash-object before compilation. The benchmark needed one GCC narrowing-conversion fix, committed to this branch.

| File | Verified Git blob SHA |
|---|---|
| kernel/src/engine.cpp | a53bb3f0c331c8484e9c62f5d44f4db86c821ab4 |
| kernel/include/rdb/engine.hpp | eec2e9299966e26abaa04fdca31558d0be9ed936 |
| kernel/tests/publication_probe.cpp | 1053525f23a705cbed3f55f9aea1922954efc92f |
| kernel/tests/publication_test.py | 11b86e64a13d7379f79de22abd32b3dfc8d32ebc |
| kernel/tests/shard_bench.cpp (fixed) | bda5c933846d9ffb431f99da7aad6d491a0d0b43 |
| benchmarks/shards/ablation.py | 0012de7233fa220c01108b174605ce7b98f7a9e6 |

GCC 14.2, C++20, -O3 -DNDEBUG -pthread -Wall -Wextra -Werror for native engine and benchmark. Linux 6.18.64 x86_64, AMD EPYC 9V74, five CPUs in affinity, cgroup quota four CPUs, 4 GiB memory. Shared virtualized environment; no dedicated disk or CPU isolation. Native API only, not SQL regression or hardware power-failure proof.

## Deterministic visibility probe

All 9 scenarios passed: bounded/heap/paged × update/insert/delete. After WAL fsync, first future version installed, coordinator paused at install-partial; both old and newly acquired snapshots see the prior LSN and exact old data via point, prefix, ASC and DESC scans. SIGKILL, reopen: whole durable transaction recovered; new commit succeeds. No partial visibility observed. This is a finite deterministic test, not a proof of all interleavings. CTest integration added, full SQL/sanitizer/Actions verification remains required.

## Native ablation pilot

Unmodified ablation runner, 8 shards, 4096 pairs, 1/8 clients, 0/20% writes, LIMIT 16/128, 128 operations/client, 2 randomized repeats: 192 runs, 110591 successful and 1 conflict abort. Snapshot, range ordering, final deltas and reopen checks passed. Ratios relative to heap/base within each matched profile. Two short trials; high variance.

| Profile | Median of 8 TPS ratios | Profiles with TPS gain |
|---|---:|---:|
| bounded/base | 0.362 | 1/8 |
| paged/base | 0.761 | 4/8 |
| heap/partition | 2.011 | 7/8 |
| heap/dirty | 1.318 | 5/8 |
| heap/budget | 0.961 | 4/8 |
| heap/publish | 0.834 | 3/8 |
| heap/snapshots | 0.975 | 3/8 |
| heap/writer | 1.044 | 4/8 |
| heap/ack | 1.018 | 4/8 |
| paged/all | 1.210 | 5/8 |
| paged/all-partition | 1.202 | 6/8 |

8 clients, 20% writes, LIMIT 128:

| Profile | TPS | all p99 us | write p99 us | GC visits |
|---|---:|---:|---:|---:|
| heap/base | 16351 | 2702.6 | 4001.5 | 319488 |
| heap/partition | 34062 | 1919.2 | 2572.5 | 307200 |
| heap/dirty | 11615 | 8569.7 | 19989.9 | 961 |
| heap/budget | 14224 | 5541.7 | 7571.4 | 857 |
| paged/base | 8340 | 15097.4 | 111837.2 | 376832 |
| paged/all | 19292 | 3656.8 | 4054.3 | 1045 |
| paged/all-partition | 13202 | 5426.4 | 18460.6 | 1089 |

GC counters are asynchronous samples, not exact timer interval attribution. Do not infer a 332x end-to-end speedup from visits. Range partition boundaries align with the benchmark data; skew and SQL index/catalog layouts require separate tests. Recommendation for follow-up: heap + range partitioning, and dirty GC measured independently on update-heavy and pinned-snapshot workloads; no default changes. Paged merging and combining all optimizations are not consistently better. Keep baseline and existing SI/WAL format. Dedicated host and full CI gates remain open.
