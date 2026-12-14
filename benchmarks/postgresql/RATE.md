# MVP-02 phase 3 — transport attribution and equal offered load

Three paths: embedded RDB Session, forked RDB server with one SQL Session/thread per private preconnected Unix stream socket, PostgreSQL libpq over local Unix socket. RDB benchmark-only framing (host-endian length, bounded to 64 KiB, status + text) is NOT PostgreSQL wire protocol. No public socket listener, authentication or production server functionality. Fork before threads; parent closes channels and waits for server shutdown; errors kill/reap child. RDB engine, schema, transaction logic, WAL and checkpoint settings unchanged. Both RDB modes verify final per-key acknowledged deltas and clean reopen; PG checks final state on a new snapshot, no restart.

Same paired-key transfer workload and independent snapshot checks as phase 2. Fixed per-worker trace and absolute deadlines staggered across workers: scheduled time = start + (operation*clients+client)*1e9/rate. One outstanding request per worker; no dropping or retrying operations. A delayed worker starts late rather than resetting its schedule. This is a fixed-rate scheduled workload with per-worker backlog, not an unrestricted asynchronous arrival queue. Service latency = finish - actual start; scheduled latency = finish - intended start (includes queueing/OS scheduling); lag = actual start - intended start. All scheduled operations drained and counted. Successful TPS uses max(nominal duration, actual wall including drain); at low load throughput capped by offered rate. Compare scheduled p99, successful TPS, aborts, and drain together. Percentiles include failed attempts unless specifically named; no coordinated-omission correction beyond explicit deadlines. Fixed-duration arrival phase (default 10s; CI 2s), not steady-state certification. Delay 0us default; configurable.

## CPU and scope

Start dedicated PG postmaster under taskset and run Python/driver under identical mask. Child RDB server and client threads inherit it. Runner checks postmaster mask; driver checks every PG backend. Does not reserve exclusive physical cores, isolate OS noise or guarantee identical NUMA placement. CI uses first two available logical CPUs. Resource metrics: driver CPU time and high-water RSS; separate RDB socket server or PG session backend CPU ticks and sum RSS at end (PG shared mappings double counted; background PG processes excluded). Not whole-cluster CPU or comparable physical memory; not physical I/O. Use dedicated host/cgroup for that. PG background remains idle during RDB cases. PG WAL position and RDB logical WAL/checkpoint counters as phase 2.

## Run

Build kernel and driver on Linux with libpq-dev. Start a fresh local PG instance under taskset with fsync/full_page_writes enabled. Export local PGHOST/PGPORT/PGUSER/PGDATABASE, use postmaster PID from that instance. Runner creates and deletes unique schemas. Never use production.

```sh
cmake -S kernel -B build/kernel -DCMAKE_BUILD_TYPE=Release
cmake --build build/kernel -j
g++ -std=c++20 -O3 -Wall -Wextra -Werror -pthread -Ikernel/include -I"$(pg_config --includedir)" benchmarks/postgresql/rate.cpp build/kernel/librdb.a -L"$(pg_config --libdir)" -lpq -o build/rate
taskset -c "$BENCH_CPUS" python3 benchmarks/postgresql/rate.py --binary build/rate --pg-pid "$POSTMASTER_PID" --clients 8,16 --hot 0,50 --writes 20,100 --rates 2000,8000 --duration 10 --trials 3 --out results/pg-rate
```

All engines verify durability/session settings as phase 2; no physical power-loss equivalence. raw.csv, summary.csv, comparison.csv, environment.json. CI matrix 8 clients, 2 offered rates, 2 hot fractions, 2 write mixes, 3 paths, 2 repeats = 48 runs; 480,000 attempts. Hosted results exploratory. Remaining: actual PG wire protocol, sustained dedicated-hardware runs across CPU/working-set sizes, whole-instance resources and comparable restart/fault models. MVP-02 stays open.
