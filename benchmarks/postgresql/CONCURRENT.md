# MVP-02 phase 2 — concurrent SQL transactions

Driver is the same C++20 program for both engines. RDB uses one embedded Engine and one Session per worker. PostgreSQL uses one persistent libpq connection per worker plus a setup/verification connection, local Unix socket recommended. PostgreSQL REPEATABLE READ, synchronous_commit=on, fsync=on, full_page_writes=on checked on every connection. RDB uses durable SI, 16 max batch, configurable artificial group delay and checkpoint every 256 commits. Embedded call vs local client/server protocol overhead is still asymmetric; not a storage-only comparison.

## Workload

512 (configurable even number) rows, paired keys, initial balances 1e9. Each operation BEGIN, two primary-key reads, optionally two updates in ascending key order transferring one unit, COMMIT. Reads assert pair sum on each snapshot. Precomputed identical per-worker pseudorandom traces, hot fraction forces pair zero, random direction, 20% or 100% write mix. Explicit RDB conflict or PG SQLSTATE 40001/40P01 counts as failed attempt, no retries; other errors fail run. RDB's combined conflict/capacity error is safe to count here because this bounded workload never creates new keys during timing. Read-only abort is an error. Verify exact per-key final sums independently from acknowledged writes; RDB reopened and verified again. PG final verification uses fresh autocommit snapshots after workers stop, not server restart. No assertion of identical successful histories across schedules.

## Build and run

Use dedicated local PostgreSQL instance; set libpq environment (PGHOST/PGPORT/PGDATABASE/PGUSER). Unique schema per case removed on exit; not production.

```sh
cmake -S kernel -B build/kernel -DCMAKE_BUILD_TYPE=Release
cmake --build build/kernel -j
g++ -std=c++20 -O3 -Wall -Wextra -Werror -pthread -Ikernel/include -I"$(pg_config --includedir)" benchmarks/postgresql/concurrent.cpp build/kernel/librdb.a -L"$(pg_config --libdir)" -lpq -o build/concurrent
python3 benchmarks/postgresql/concurrent.py --binary build/concurrent --clients 1,2,4,8,16,32 --hot 0,50 --writes 20,100 --keys 512 --ops 128 --trials 3 --delay-us 0,100 --out results/pg-concurrent
```

All clients warm up, then synchronize on a barrier. Closed-loop (one outstanding transaction per client), timing from simultaneous start to final worker completion; includes conflicts/rollback, not setup or final verification. Wall TPS and attempts/s, successful read/write counts, write abort rate, all-operation p50/p95/p99 plus successful write/read and failed-attempt p99, RDB logical WAL/fsync/checkpoint deltas, PG cluster WAL insertion bytes, driver CPU and peak RSS. Driver CPU/RSS excludes PG server and is not an equal-scope resource comparison; peak RSS includes setup. RDB checkpoint metrics can straddle timer boundary. PostgreSQL WAL delta includes background activity. Raw samples, per-trial summary, median comparison, environment saved. Vary --keys and --data-dir for larger working sets/storage. CI uses two short trials and 64 attempts per worker; p99 at small N is only indicative. No open-loop equal offered load, CPU pinning of all server processes, power failure, matched restart, or system-wide resource measurement yet. Do not select architecture from hosted CI. Compare delay 0 vs 100us to quantify impact of fixed wait, not to assume its cause in all workloads.
