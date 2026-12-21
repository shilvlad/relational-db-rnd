# MVP-02 — matched SQL comparison, phase 1

This is a **single-session end-to-end baseline**, not a database-engine-only comparison. RDB uses persistent CLI pipes, PostgreSQL persistent psql over libpq (prefer Unix socket on the same host). No per-operation process launch. Both parse SQL and return text; psql formatting and protocol are included. Run on a dedicated Linux machine and dedicated PostgreSQL instance; never on production. Hosted CI only establishes reproducibility/correctness and exploratory performance.

## Run

Build kernel in Release mode. Install PostgreSQL 16 client/server. Create an isolated instance with fsync=on, full_page_writes=on. Set PGHOST, PGPORT, PGUSER and PGDATABASE (libpq environment). The runner creates a unique temporary schema per trial and drops only that schema; use an account allowed CREATE SCHEMA and read settings/WAL LSN.

```sh
cmake -S kernel -B build/kernel -DCMAKE_BUILD_TYPE=Release
cmake --build build/kernel -j
python3 benchmarks/postgresql/run.py --rdb build/kernel/rdb-cli \
  --rows 2000 --ops 500 --trials 5 --out results/pg-local
```

Add --local-pg-process only if PostgreSQL backend PIDs are visible in the same trusted local PID namespace. Specify --data-dir to choose RDB storage location, preferably on same filesystem/device as PostgreSQL. Temporary RDB databases are deleted. No server-wide setting changes or PostgreSQL shutdown by runner.

## Workload and fairness

Identical deterministic account/order fixture, signed integer columns, indexes on (bucket,balance) and account_id, batch-load 128 rows/transaction (outside measurements), ANALYZE for PG, identical warm-up point reads. Each trial alternates engine order, uses a new database/schema and same trace seed. Read queries compare exact sorted text rows to independent Python model; final full data comparison and RDB reopen verification. Ten workloads: point, range, Top-N, full scan, grouped aggregate, two-table JOIN, autocommit INSERT and UPDATE, durable two-row update transaction (BEGIN/two UPDATE/COMMIT), sequential 80/20 mixed. PostgreSQL uses REPEATABLE READ and synchronous_commit=on, checks fsync and full_page_writes. RDB SI and fsync-before-ACK. No concurrent clients or conflict/retry comparison yet. No crash/power-loss equivalence inferred. Default RDB checkpoint every 256 commits; PostgreSQL defaults differ. Dataset remains in RAM, live-key cap enforced.

## Outputs

raw.csv per operation; summary.csv per engine/workload/trial with p50/p95/p99 and service_ops_sec = N / sum of measured operation latency. This is reciprocal mean service latency, **not saturated throughput**; excludes Python oracle, setup and warm-up. Timer includes IPC, SQL parsing, result formatting and collection. For small samples p99 is approximate. environment.json records seed/config, commit, host/CPU/affinity/device, PG version/settings, process CPU/RSS (RDB CLI process includes kernel; PG backend only, excludes shared server workers and psql; RSS includes shared mappings), PG cluster-wide WAL insertion position delta (other activities may contribute), RDB logical WAL bytes/fsyncs and checkpoint bytes/count observed during measured interval, RDB clean reopen to first query and final file size. Counters do not measure physical device writes; checkpoint completion may overlap measurement boundary. No PostgreSQL restart/recovery timing in this phase: runner does not stop the external server. No equivalence asserted for memory, WAL volume, or recovery. CPU stats coarse OS ticks. Results are not evidence of architectural superiority.

Remaining MVP-02: native API vs protocol overhead isolation, multiple concurrent clients, equal CPU budgets and offered load, sustained workloads, server-wide CPU/RSS and I/O attribution, matched restart and fault models, dedicated hardware runs. Keep card open until these gaps are addressed. CI uses isolated local PG16 and publishes raw/summary/environment artifacts.

## Same client and transport comparison

`wire.py` complements (does not replace) the CLI/psql comparison. Both databases use the **same libpq PQexec implementation and IPv4 loopback TCP**, text simple query, no TLS. The runner explicitly connects to 127.0.0.1; start a disposable PostgreSQL instance listening there (do not change a production instance), with permissions to create/drop unique test schemas, then:

```sh
export PGPORT=55432 PGUSER=bench PGDATABASE=postgres
python3 benchmarks/postgresql/wire.py --rdb-server build/kernel/rdb-server \
  --rows 2000 --ops 500 --batch-rows 16 --trials 5 --out results/pg-wire-local
```

Uses Python standard library and system libpq (e.g. libpq5 in Ubuntu). Both sides run the same 10 existing workloads plus atomic batch INSERT, verify affected-row command tags, exact oracle, complete final state and RDB restart. Batch setup uses identical 128-row statements; PG ANALYZE is untimed. No PG server start/stop by runner, no production data, no server-wide setting changes. Outputs raw.csv, summary.csv (statement ops/sec, rows written/sec, p50/p95/p99), environment.json. Batch INSERT counts one operation per statement; row throughput is separate. Alternates test order and uses the same deterministic trace per trial. Same client removes interface asymmetry but not other architectural differences (checkpoint policies, memory limits, server execution, hardware). Sequential service latency is not saturated throughput. Dedicated equal-budget runs still required.

### Prepared mode

Use the same command with `--prepared --out results/pg-prepared-local`. Fixed numeric benchmark statements are parameterized (not arbitrary SQL); both engines use named PQprepare once per template outside the timed interval, then PQexecPrepared over identical TCP. Transaction boundaries are included in durable operations; each execution waits for Sync/ReadyForQuery. The existing independent oracle, affected-row tags, final state and RDB reopen checks are unchanged. Batch INSERT is capped at 85 rows in prepared mode (256 parameters). CI runs the same workload in simple and prepared modes and publishes separate artifacts. This measures client-facing service latency, not merely CPU execution or plan-cache speed; RDB caches lexical tokens and selected compiled plans; exact transaction-local catalog comparison guards the compiled path. Other shapes and catalog mismatches use the generic parser.


### RDB plan cache ablation

Two paired experiments, with order alternated per trial:

```sh
# Same process, native Session API; no network or commit timed:
build/kernel/rdb-prepared-native 2000 5
# Same libpq TCP, fixtures, WAL, checkpoint policy and oracle, no PG needed:
python3 benchmarks/postgresql/wire.py --rdb-server build/kernel/rdb-server \
  --cache-ablation --rows 512 --ops 100 --batch-rows 16 --trials 5 --out results/rdb-plan-ablation
```

The native probe compares mean per-call nanoseconds within each trial, then reports medians of those means. It times point SELECT, key UPDATE and two-row INSERT inside one explicit transaction that rolls back; preparation, setup, oracle and rollback are untimed. This isolates the execution path, **not durable write throughput**. The TCP ablation compares sequential service rates (cache/generic), including durable commits, with the same restart oracle. It does not claim that their difference measures absolute network or WAL time. Uncached workloads provide noise/control cases; both arms build prepared metadata and differ only during execution. Neither pilot replaces dedicated hardware results.
