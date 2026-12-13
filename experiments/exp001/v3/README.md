# EXP-001 v3: offered-load and transport

V2 remains the closed-loop control (including direct shared baseline). V3 is a separate open-loop harness for routed shared, affinity and owner modes. Do not compare absolute V2 and V3 numbers. A direct open-loop baseline with independent load generation is future work.

## Design

- Fixed aggregate arrival rate, deterministic equally spaced deadlines staggered across producer threads; identical traces for matched cases. Producers do not wait for replies. Overdue arrivals are attempted in bounded catch-up batches, not silently rescheduled. Generator delay is measured.
- One bounded ring per producer/worker pair. SPSC uses acquire/release publication, separately aligned head/tail and one producer/consumer; mutex variant uses the same ring plus mutex. Both poll/yield; mutex here is not V2's blocking FIFO. A full ring rejects the remainder of an incoming batch immediately. Outstanding work includes up to one popped batch per channel being processed; the ring capacity is not a global memory limit.
- Batch is a maximum, not a forced wait: group already-due operations by destination and publish once; report actual publication count and max accepted batch. Compare batch 1/8/32. Both transports use the same policy.
- At the end, drain accepted operations and verify every key's accepted write count, unique increment versions and timestamp-ordered single-key counter histories. Timestamp ties limit ordering resolution. No ACID, durability or SQL claims.
- Worker first-touch initializes aligned rows after pinning. Main first-touch initializes before workers. Linux allocator boundary pages and other allocations are not NUMA controlled. Pin uses sorted allowed logical CPU IDs; choose masks intentionally.

## Smoke

```sh
python3 experiments/exp001/v3/run.py --workers 1,2 --keys 1024 --rates 10000,1000000 --duration-ms 20 --workloads uniform,hot --batches 1,8 --capacities 4 --trials 1 --out results/v3-smoke
```

Dedicated single-socket screening (select appropriate CPUs via taskset, at least 2 logical CPUs per worker with one client each):
```sh
taskset -c 0-15 python3 experiments/exp001/v3/run.py --workers 4,8 --rates 100000,500000,1000000 --duration-ms 1000 --keys 65536 --batches 1,8,32 --workloads uniform,local,zipf,hot --trials 5 --pin --first-touch worker --out results/v3-host
```
Start with a small matrix; per-run trace cap 5 million operations, 8 million ring slots. Traces, history and latency vectors consume memory outside the row working set.

## Perf / NUMA protocol

On a dedicated Linux host inspect `lscpu -e=CPU,CORE,SOCKET,NODE`, `numactl --hardware`, `perf list` and perf permissions. Choose actual CPU lists rather than copying the example. Install perf matching kernel and numactl. On a two-node host with CPUs 0-15 on node 0, compare identical CPU mask with memory policy `numactl --physcpubind=0-15 --membind=0` versus `--membind=1`, prefixing the same runner command, separate output dirs; verify effective NUMA policy and placement externally. Alternatively compare main vs worker first-touch with a cross-node CPU mask and default local allocation. Main thread placement is not controlled by the runner; for precise experiments bind its setup CPU externally. `--perf` wraps each case with perf stat and emits perf-<case_id>.csv (cycles, instructions, cache-misses, context-switches, cpu-migrations, task-clock). It fails on unavailable counters; record multiplexing and avoid comparing different event availability. **Counters cover the whole process including setup, validation and drain**, not just the timed region. Do not report them as measured-region cycles/op. Region-specific counters and NUMA placement auditing remain follow-ups. No perf/NUMA hardware results claimed by CI.

## Metrics

- offered, completed, rejected, in_window; completions during offered window / window duration; completion throughput over window + drain.
- p50/p99/p99.9 from scheduled arrival to finish, including backlog and generator lag; p99 generator dispatch lag and attempt-to-finish. Latency conditional on accepted requests; always report rejection rate beside it. Zero accepted => no meaningful latency. p99.9 flagged low sample below 100k completions per run.
- drain_ns, total publish attempts, max actual accepted batch, CPU ns/completed over gate through join (includes idle polling, 1ms start delay and drain).
- Raw CSV, per-case medians, min/max throughput, seed, topology, source hashes and compiler metadata. CI exercises correctness only. Report same offered load, rejection rate, latency, CPU, throughput, generator lag and drain together; no architecture conclusion until hardware tests.
