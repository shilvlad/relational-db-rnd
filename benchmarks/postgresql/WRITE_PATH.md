# Write-path, SQL and simple-query wire iteration

Motivation: local MacBook/Docker sequential SQL comparison had 2.085x point, 1.945x range, 1.705x top-N vs PG16 but much slower write and JOIN. Concurrent comparison (72 runs, 138240 attempts, exact oracles passed) showed RDB mixed 1.23–1.70x PG with delay=0, 100% write 0.516–0.800x, worse p99. All eight matched profiles benefited from removing fixed 100us wait. The concurrent RDB uses embedded SQL; PG uses libpq; the original benchmark used distinct CLI transports. Results do not isolate engine performance.

## Durable path

- Options.wait_us defaults to zero. Group commit still batches queued requests; --wait-us 100 restores former setting. No fsync elision.
- CRC32C table-driven portable implementation and append_frame directly into reused WAL batch vector. Format v5 unchanged; independent Python bitwise CRC decoder validates old/new compatibility in existing crash tests.
- --profile-commits 1 and .commit-profile: cumulative batch/request/accepted counts; queue time is SUM per request (not coordinator wall time); validation excludes encoding; write, fsync, install/publication, ack, checkpoint coordinator, background image worker, skipped checkpoints. Counters sampled independently; post-ACK work can straddle timer boundaries. No exact latency attribution from summing all counters. .metrics schema unchanged.
- --gc dirty --idle-gc-ms 10: opt-in coordinator idle sweep; no parallel storage mutators. Old snapshots pin versions; bounded GC is per-shard key budget, not memory limit. Idle sweeps can revisit pinned survivors; no automatic abort. Default full GC remains.
- --background-checkpoint 1: coordinator captures a consistent image and old WAL offset; background worker encodes/writes/fsyncs temp image; coordinator later appends complete durable suffix under exclusive writer ownership, fsyncs temp, atomically renames and fsyncs directory. Until replacement, old WAL remains authoritative. Maximum catch-up 16 MiB, otherwise discard candidate and retry after next checkpoint interval. Temp image dropped on clean shutdown if unfinished (WAL retains every ACK); recovery removes stale temp. Capture and finalization still block coordinator; background write may compete for I/O and memory. Not a complete background scheduler. Default synchronous checkpoint unchanged. Test-only RDB_CHECKPOINT_TEST_GATE pauses worker after image sync (30s bounded wait); do not set outside tests.

## SQL

Full scans visit snapshot-visible blobs directly under one shard latch; private writes shadow committed values. Visitor cannot call engine/transaction APIs. Full-scan aggregation and joined aggregation avoid intermediate row maps. Explicit join methods preserved; implicit inner join with right-side filter uses hash with safe filter pushdown. Left-join semantics unchanged. This is a heuristic, not a cost-based optimizer. Long scans hold shard read latch; test p99 under mixed workload.

## Wire

rdb-server DATABASE_DIRECTORY --port 55433 --clients 16 --shards 1
Listens ONLY on IPv4 loopback; Linux, local disposable database. Protocol 3.0 simple Query and bounded extended protocol (see kernel README), SSL/GSS refusal, trust-only startup, typed RowDescription/DataRow, command tags, transaction ReadyForQuery, failure/rollback, bounded sessions and graceful SIGTERM/SIGINT. Uses same Engine and independent Session per connection. No auth, TLS, users/databases, cursor suspension, cancellation, multi-statement Query, catalog introspection, SET/SHOW compatibility or DBeaver support. Advertises server_version 16.0 solely for client compatibility, not PostgreSQL identity. No external bind option. All clients share the same database directory; startup database/user values do not enforce permissions. Do not expose to untrusted clients.

```bash
cmake -S kernel -B /tmp/rdb-build -DCMAKE_BUILD_TYPE=Release
cmake --build /tmp/rdb-build -j4
ctest --test-dir /tmp/rdb-build --output-on-failure
mkdir -p /data/wire-demo
/tmp/rdb-build/rdb-server /data/wire-demo --port 55433
# In another shell in same container:
psql -X -h 127.0.0.1 -p 55433 -U demo -d demo
```

One statement per Query, e.g. CREATE TABLE t (id BIGINT PRIMARY KEY, n BIGINT); then INSERT, SELECT, UPDATE, BEGIN/COMMIT/ROLLBACK. SQL CLI unchanged. psql meta commands querying pg_catalog are unsupported. For a test with user data already present, close existing CLI first or use a new directory.

## Write-path ablation

```bash
g++ -std=c++20 -O3 -Wall -Wextra -Werror -pthread -Ikernel/include -I"$(pg_config --includedir)" benchmarks/postgresql/concurrent.cpp /tmp/rdb-build/librdb.a -L"$(pg_config --libdir)" -lpq -o /tmp/rdb-build/concurrent
python3 benchmarks/postgresql/write_path.py --binary /tmp/rdb-build/concurrent --clients 1,8,16 --writes 20,100 --keys 2048 --ops 512 --trials 3 --out /data/write-path-01
```

Five profiles: baseline, dirty, background, combined, no-checkpoint (attribution only, still durable WAL, growing log). All use delay=0 and same trace, native SQL. Every driver run verifies snapshot, committed deltas and reopen. Read summary.csv for TPS, write p99, commits/fsync, phase times, GC visits; raw.csv and trials.csv retained. Compare against new baseline; old measurements used previous code. Existing concurrent.py interface unchanged when RDB_BENCH_PROFILE is unset. No throughput/p99 claim before tests. Same-protocol simple/extended comparisons are in wire.py. Need auth and TLS before exposing service, true background GC with memory budgeting, and dedicated hardware.
