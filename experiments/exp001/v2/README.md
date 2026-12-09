# EXP-001 v2: execution, routing and synchronization

## Research questions

1. Does ownership reduce synchronization cost relative to the same routed baseline?
2. Does that compensate for cross-core request transport relative to direct shared access?
3. How do locality, skew, write ratio, cache footprint and transport affect throughput, tail latency and CPU consumption?

| Mode | Access | Transport |
|---|---|---|
| direct | client executes under striped mutex | none (CSV label scan is a placeholder) |
| shared | round-robin worker executes under striped mutex | scan or queue |
| affinity | owner worker executes under same mutex | scan or queue |
| owner | owner worker executes without row mutex | scan or queue |

Scan is the v1 polling/yield mailbox. Queue is a mutex-protected per-worker FIFO with condition variable and atomic wait/notify for the reply. Both allow one outstanding operation per client, so queue depth is bounded by the client count. Queue is a blocking baseline, not a purported optimal transport.

All modes use identical seeded request traces within a matched case, identical 64-byte row layout, same striped mutex count when applicable. Uniform, hot (50% key zero), Zipf (exponent 1.1 over key rank), local (95% keys in client's assigned partition); write mix configurable. All operations are single-key read/increment. No SQL, WAL, MVCC, multi-key transactions or durability claims.

## Linux build and execution

Python 3.9+, GCC 12+ with C++20, Linux affinity API. Use a fresh output directory for each run. Quick correctness run:

```sh
python3 experiments/exp001/v2/run.py --workers 1,2 --keys 1024 --write-pct 0,20,100 --ops 1024 --trials 1 --verify --out results/exp001-v2-check
```

ThreadSanitizer run (do not use timing results):

```sh
python3 experiments/exp001/v2/run.py --workers 2 --keys 64 --workloads uniform,hot --write-pct 20,100 --ops 512 --trials 1 --verify --tsan --out results/exp001-v2-tsan
```

Initial dedicated-host matrix (requires >= 16 allowed logical CPUs and sufficient physical cores; use taskset to choose topology explicitly):

```sh
python3 experiments/exp001/v2/run.py --workers 1,2,4,8 --keys 1024,65536,1048576 --write-pct 5,20,80 --workloads uniform,local,zipf,hot --ops 250000 --sample-every 4 --trials 10 --pin --out results/exp001-v2-host
```

Run smaller slices first to size runtime and RAM. For 32 workers with one client each, select >=64 allowed logical CPUs; do not assume logical CPUs are independent physical cores. The trace limit is 50 million entries across clients, and 100000 with history verification. Data, expected counters, traces and Zipf CDF require additional memory beyond the working set. The flags record thread counts and affinity; pin assigns sorted allowed CPU IDs (workers first, then clients), not NUMA-aware allocation. Memory currently first-touched by the initializing thread. Compare same worker/client counts on the same host and use topology-specific taskset masks for experiments. Direct uses fewer threads than routed modes at the same client count: report both CPU ns/op and wall throughput. Same CPU-budget comparisons need separate direct runs with more clients; request streams and offered concurrency will then differ, so report separately rather than conflating.

## Measurements and correctness

- raw.csv contains every run, seed, mode, workload, thread count, data size, write ratio, sampling, p50/p95/p99/p99.9 and CPU ns/op. Each row is a separate process, randomized order per trial.
- summary.csv contains per-case medians, throughput range and minimum sample counts. p99.9 is flagged low-sample if <100000 samples per run (fewer than ~100 upper-tail observations); this is only a heuristic, not a confidence guarantee.
- environment.json contains source/runner hashes, git HEAD, compiler, host topology, cgroup limits and parameters.
- Throughput excludes warmup. Latency is client-observed closed-loop latency of sampled operations. CPU time is process CPU time after warmup barrier until thread joins; includes idle/polling and small teardown overhead, excludes trace generation and validation.
- Per-key final values checked on all runs. Optional --verify records invocation and response events using a shared atomic counter; checks each key's returned versions and real-time ordering (single-key counter linearizability; locality/compositionality). Verification perturbs performance, so never use it for speed comparisons. TSAN only checks executions exercised; not a proof of absence of all races.
- Use CI for correctness only, not hardware performance evidence. Initial screening requires pinned repeated measurements, varied stripe count, independent runs and same CPU topology. Long-duration/open-loop offered-load, batching, NUMA first-touch, hardware performance counters and multi-key atomic transactions remain follow-ups.
- No architecture decision before EXP-001 results and EXP-006 cross-shard costs.

