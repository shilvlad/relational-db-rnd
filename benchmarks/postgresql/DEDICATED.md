# MVP-02 phase 5: concurrent crash + dedicated suite

Concurrent crash runs use one isolated RDB server process with private inherited Unix sockets and one SQL session/thread per client; PostgreSQL uses private local instance plus one persistent psql connection per client. No listener or production interface added to RDB. Every client first commits its unique two-row transactions concurrently. Then all clients stage two inserts; at a second barrier all (all mode) or half (mixed mode) submit COMMIT without reading any response. Remaining mixed clients never submit COMMIT. Kill the server/process tree. Check every previously acknowledged ID, both-or-neither outcome for submitted IDs, absence of unsubmitted IDs, exact row payloads, secondary-index range and successful durable append. No conflict workload (distinct keys), no physical power-loss model. The sends happen concurrently, not necessarily execution/flush at the instant of kill. PostgreSQL forced checkpoint before final wave when enabled, RDB periodic interval; policies not identical. Baseline throughput and p99 include concurrent client dispatch, not same transport. Recovery includes startup. CI 64 cases (2 engines × 2 client counts × 2 checkpoint settings × 2 modes × 2 delays × 2 repeats), 32 acknowledged baseline tx/client. Raw and summary artifact.

## Dedicated host

Recommended Linux, non-root, 8+ dedicated physical cores (32 for scaling tests), NVMe, >=16 GB RAM. Install C++20 GCC, CMake, Python 3.9+ with Linux pidfd support, PostgreSQL 16 binaries and libpq-dev. Use a short existing directory on test filesystem (Unix socket path limit). Choose CPU mask from lscpu, do not assume numbering or SMT mapping. The suite creates a private PG instance and disposable RDB directories on the same filesystem; no existing DB used. Output path must not exist. Source tree tracked files must be clean. Dedicated script defaults to full profile, smoke verifies orchestration first.

```bash
export BENCH_CPUS=0-7   # example only; choose actual available cores
export BENCH_DATA=/mnt/bench
export BENCH_OUT="$HOME/rdb-results-smoke"
BENCH_PROFILE=smoke bash benchmarks/postgresql/dedicated.sh

export BENCH_OUT="$HOME/rdb-results-full"
BENCH_PROFILE=full bash benchmarks/postgresql/dedicated.sh
```

Full suite runs sequential, concurrent closed-loop, rate-controlled, sequential crash, concurrent crash. Outputs per phase plus commit/hardware/filesystem/CPU metadata. Full rate matrix has 10-second arrival windows, three repeats; for longer 60–120s targeted runs use rate.py directly with rate*duration/client <=100000. All clients and PG instance inherit mask, not exclusive reservation by script. Repeat with different CPU masks, use isolated host, measure system-wide resources separately (cgroup/perf), keep raw files. Existing RDB key cap limits working set; no larger-than-RAM test yet. Dedicated hardware availability remains required; CI smoke is not dedicated performance evidence.
