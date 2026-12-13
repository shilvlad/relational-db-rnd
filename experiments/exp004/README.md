# EXP-004 — durable WAL and group commit

Independent standalone Linux log-service prototype. This is **not yet integrated with EXP-002/003 MVCC**. All three policies append the same complete atomic two-key transfer records, acknowledge only after a successful fsync covering the record, and recover the same deterministic final balances from the log. No database pages or checkpoint yet.

## Format v1 (little endian)

32-byte header: magic u32, format u32, key count u64, initial balance u64, reserved u32=0, CRC32C u32 (first 28 bytes).
48-byte record: magic u32, format u32, contiguous LSN u64 starting at 1, transaction ID u64, debit key u64, credit key u64, amount u32=1, CRC32C u32 (first 44 bytes). A record represents the entire transfer, not separate debit/credit log fragments. The CRC32C check vector is tested. File is created with O_EXCL, header fsynced, parent directory fsynced before requests. The runner also syncs the selected directory's parent; use a pre-existing durable directory for real tests.

Single WAL writer assigns LSN in queue order; partial writes and EINTR handled. Write/fsync errors are fail-stop, no failed batch is acknowledged. Client requests remain alive until acknowledged. Acknowledgment occurs after the covering fsync, not after write. No retry/dedup API, no append-to-existing-log, no live database state, no checkpoint or rotation. Recovery is read-only and returns count, ignored incomplete final bytes, and balance checksum. Reject any invalid complete record (even at EOF), discontinuous LSN, duplicate/zero transaction ID, invalid transfer, corrupt header; never silently truncate a complete corrupt record. An incomplete trailing record is ignored; any complete valid but unacknowledged transaction may be replayed. A missing complete suffix cannot be detected from this file alone; acknowledged-prefix validation requires an external record of observed acknowledgments. CRC is accidental corruption detection, not authentication.

## Policies

- sync: batch 1, same queue and writer as other policies, one fsync per transaction.
- group: up to configured batch cap; wait at most configured microseconds for additional requests, 0 means no deliberate wait.
- adaptive: cap 64; wait up to min(configured delay,50 us) only when previous batch had at least two records, otherwise immediately flush available requests. This is a fixed exploratory heuristic, not a latency controller. Closed-loop clients each have at most one outstanding transaction, so actual batch size cannot exceed client count.

## Run

```sh
python3 experiments/exp004/run.py --clients 1,4,16 --ops 256 --trials 3 --crash-check --out results/exp004-pilot
```

Dedicated storage run: use `--data-dir /path/to/existing/test-volume` and increase ops, trials and client count (1,4,16,32,64). Use a new output directory. WAL files uniquely created per run and removed only after successful replay. Do not use valuable data paths. Record filesystem, mount/device metadata, host topology and write-cache policy; confirm whether the storage stack honestly honors fsync, including hypervisor/controller and power-loss protection. The crash-check currently uses a temporary directory on the system temp filesystem, independent of --data-dir.

## Checks / metrics

Independent Python decoder checks CRC, LSN, transfer and replay checksum. Deterministic SIGKILL fixtures: partial record, after full write before sync, after sync before ack, after ack. All byte-prefix truncations of a two-record WAL, every single-byte one-bit flip, five CRC-valid semantic corruptions. Live-service SIGKILL tests for each mode check every externally observed acknowledgment's ID/LSN in recovered records. Normal benchmarks verify all acknowledged records and exact per-key balances. TSan and ASan/UBSan separately exercise the service.

Record commits/s, client latency p50/p99/p99.9, sample count, fsync count/time, actual batch sizes, delayed batches, logical WAL bytes, recovery duration. Timer excludes initial file creation, replay and validation. p99.9 low-sample flagged below 100k observations. Recovery timing is warm-cache, not power-loss restart time. fsync calls exclude initialization and directory syncs; byte count excludes header, filesystem journal and device write amplification. CSV output and environment include matched seed, hashes and filesystem.

SIGKILL is **process failure, not power failure**; Linux page cache remains. Valid unacknowledged writes may survive. These tests do not establish device-level durability or recovery from arbitrary torn sectors. Hosted CI timings are exploratory, filesystem/cache-dependent, unpinned and not production TPS. Dedicated physical storage tests, fsync failure injection, power-loss fault model, WAL checkpoint/recycling and atomic durable MVCC integration remain follow-ups.
