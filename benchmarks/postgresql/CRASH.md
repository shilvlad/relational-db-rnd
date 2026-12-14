# MVP-02 phase 4 — process crash and recovery comparison

Each run uses a **new disposable database**. The script starts its own PostgreSQL postmaster in a private temporary directory and process group, listening only on a private Unix socket (trust auth restricted by directory permissions). It never connects to or stops an existing server. RDB uses its standalone CLI. Both engines have durable commits enabled. PostgreSQL full_page_writes and fsync on, synchronous_commit on; RDB fsync before ACK. Same ledger schema, secondary index on txid, sequential transaction workload: insert two rows with unique transaction ID and opposite balances. Every confirmed commit is recorded by the independent client. All recovered rows must correspond to confirmed transactions or the one explicitly submitted but unacknowledged transaction, with both rows or neither; transactions not submitted for commit must be absent. Verify representative secondary-index results, then append and verify a new durable transaction after recovery. No claims of identical uncertain outcome across engines.

## Cases

- open: kill with both INSERT statements acknowledged but COMMIT not submitted.
- ack: kill immediately after confirmed COMMIT.
- race: submit COMMIT and kill without consuming response, at configurable 0/200/1000 microsecond delays. These are client-side delays, not guaranteed server-internal crash stages. An unacknowledged transaction may be recovered or absent; either is legal.

RDB SIGKILL of the whole CLI process. PostgreSQL freezes the dedicated postmaster and descendant tree, then SIGKILLs the tree using Linux pidfds (including children with separate process groups); waits for live members to disappear and restarts the same cluster. The freeze/kill window is part of the client-side fault model, not an instantaneous physical failure. This is **process failure, not power loss, kernel panic, torn sector or hardware cache failure**. OS page cache remains. PostgreSQL readiness polling and psql process startup are included in time-to-first-successful-query; RDB CLI startup and first query included. Not isolated redo-only latency. RDB checkpoint disabled or every N commits (includes setup commits); PG automatic checkpoint deferred by large timeout/WAL budget, with explicit CHECKPOINT before measurement and every N confirmed transactions if enabled. PG forced checkpoints are deliberately synchronous outside transaction latency samples; RDB checkpoint runs on writer after ACK and can delay subsequent transactions. Policies are not equivalent, and WAL/latency values are descriptive rather than fair checkpoint throughput claims.

## Run

```sh
cmake -S kernel -B build/kernel -DCMAKE_BUILD_TYPE=Release
cmake --build build/kernel -j
python3 benchmarks/postgresql/crash.py --rdb build/kernel/rdb-cli --pg-bin /usr/lib/postgresql/16/bin --transactions 128 --checkpoints 0,32 --race-us 0,200,1000 --trials 2 --out results/pg-crash
```

Run as non-root Linux user with installed PG16 binaries and Python 3.9+ on Linux with pidfd support. Use --data-dir on target filesystem (short path for Unix socket). 40 isolated CI runs, 128 confirmed baseline transactions each, 2 engines x 2 checkpoint settings x 5 kill cases x 2 repeats. Capture raw.csv, summary.json, environment.json. WAL logical bytes measured before final crash-target transaction; PG cluster insertion LSN delta includes server activity, RDB frame bytes not equivalent physical writes. Allocated file bytes at crash: PG pg_wal files only vs RDB combined image/WAL file, not comparable. p50/p99 transaction response time excludes explicit PG checkpoint commands; forced checkpoint latency reported separately. Small sample percentiles and hosted hardware exploratory. Sequential workload only, one potentially unknown transaction per run; concurrent multi-inflight crash test remains necessary. No device durability claim. Compare with existing RDB deterministic internal fault-stage suite; not replaced by this test.
