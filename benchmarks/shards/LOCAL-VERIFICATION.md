# PR #41 — independent native verification (2026-12-14)

GitHub Actions returned failures without steps/logs (404 BlobNotFound), including unchanged R&D jobs; cause unknown. Repeated runs did not establish a build result. Local native verification instead used byte-identical GitHub blobs, checked via git hash-object.

| Source | Git blob SHA |
|---|---|
| kernel/src/engine.cpp | a53bb3f0c331c8484e9c62f5d44f4db86c821ab4 |
| kernel/include/rdb/engine.hpp | eec2e9299966e26abaa04fdca31558d0be9ed936 |
| kernel/tests/shard_bench.cpp | f7d8389084cf464dee9123a82cc4870a023c8d31 |
| benchmarks/shards/ablation.py | 0012de7233fa220c01108b174605ce7b98f7a9e6 |
| kernel/tests/publication_probe.cpp | 2be3b3be405ceb62e6f1ae843f5cf2b81779940c |
| kernel/tests/publication_test.py | f7d31e10e89fa83f99cd4633a0b7da8d6830114a |

Local Linux x86-64, GCC 14.2.0, Intel Xeon Platinum 8573C reported by VM, allowed CPUs 0–4, cgroup quota 4 CPUs and 4 GiB, overlay filesystem. Not dedicated hardware. Release build with -O3 -Wall -Wextra -Werror. Fixed benchmark narrowing conversion. Native API only, not full SQL integration or TSan.

* Release ablation: default matrix, 192 runs, 110589 successful and 3 first-committer-wins conflicts, all snapshot/range/final-state/reopen checks passed.
* ASan/UBSan: 24 smaller runs (4 clients, 512 pairs, span128, limits16/128, 20% writes, 64 ops/client, one repeat), 6143 successful and 1 conflict, all oracles passed without reported sanitizer errors.
* New install-partial fault point, immediately after first installed key and before global LSN publication. Deterministic native probe checks old and freshly registered snapshot point/range/full reads while writer paused, SIGKILL, recover both durable values and append. Both hash and explicit range partition passed in release and ASan/UBSan.
* SQL crash suite expanded from 18 to 20 kill boundaries per configuration; not run locally, pending CI.

## Pilot: 8 clients, 8 shards, 8192 rows, LIMIT 128

Median of two runs. TPS relative to heap/base.

| Candidate | Read-only TPS ratio | Mixed 20% writes ratio |
|---|---:|---:|
| heap/base | 1 | 1 |
| paged/base | 0.532 | 0.757 |
| heap/partition | 1.985 | 1.235 |
| heap/dirty | 1.323 | 1.273 |
| heap/budget | 1.430 | 1.287 |
| heap/publish | 1.033 | 1.188 |
| heap/snapshots | 1.338 | 0.855 |
| heap/writer | 1.152 | 1.176 |
| heap/ack | 1.260 | 1.066 |
| paged/all | 1.066 | 1.311 |
| paged/all-partition | 2.466 | 2.244 |

Heap/base 56497/14825 TPS; paged/all-partition 139344/33261 TPS. Mixed heap/base/dirty median GC visits 319488/893; asynchronous sampled counters, not exact interval attribution. Mixed heap/budget write p99 18.13ms vs heap/base 3.81ms; throughput does not establish a tail-latency win. Range partition boundaries are balanced for this fixture and not proof for skewed SQL workloads. All-partition and heap/partition improved TPS in 8/8 profiles; paged alone 2/8. No default changes. Next: longer paired runs with pinned snapshots and skew, memory/backlog + per-class latency; full SQL and TSan CI before promotion.

Raw CSV, summary CSV and environment metadata are in the local results archive supplied in the conversation. Release raw.csv SHA256 eef5051a5bc95a4bbd3459e06cd3a61f374165bec5a674fa6b44a7674cab3217; summary.csv 34f300d1663a3b30be78dd86f04311898a2bb7385e0ea7ff4722524d46e74f83; environment.json c37c5b48782794c9f1b3e3739ce50bec3857a8212d5b81b019b5e2cdffd8f342. Environment commit is a temporary local subset repository, not upstream.
