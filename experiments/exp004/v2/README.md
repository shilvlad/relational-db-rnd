# EXP-004 v2 — integrated durable hybrid MVCC

First integrated research engine, independent of the still-open EXP-002/003 stack. Ports fixed K=32 hybrid after-image/undo representation and first-committer-wins SI, and combines them with the single WAL writer and fsync-before-ack protocol. Does not import or modify earlier prototypes. The writer owns validation, LSN assignment, WAL append, fsync, installation, publication and checkpoint rotation. Readers may access the previous published snapshot while disk I/O runs. Global state shared_mutex protects rows and active snapshot registry. This intentionally conservative baseline is NOT the parallel publication frontier, adaptive admission or shard-per-core architecture. Each modeled transaction transfers one unit between the two known keys in a disjoint pair; no generic SQL or arbitrary write sets.

## Commit protocol

1. Register a snapshot under state latch; read both values from it.
2. Enqueue proposed after-images. Single writer batches requests; validate latest timestamp <= snapshot and reject overlapping write sets within the batch (first-committer-wins).
3. Assign contiguous LSN to accepted transactions only. Append complete checksummed records, fsync. No failed batch acknowledgment; I/O/allocation failure is fail-stop. A valid unacknowledged record can recover.
4. Under exclusive state latch install both versions per accepted transaction, advance published to last durable LSN. Release latch. Signal clients success or conflict. Old snapshots remain pinned until token destruction.
5. Periodically (after each batch) reclaim history below oldest active snapshot; if threshold reached, checkpoint before processing next batch. GC is writer-driven, not a separate worker.

## On-disk format v2 (incompatible with standalone v1 WAL)

A single data.rdb contains checkpoint image + WAL suffix. Little endian: 32-byte image header (magic u32, format u32=2, key count u64, base LSN u64, initial balance u64), 8-byte mutable balance per row, CRC32C u32 over header+balances. Remaining row payload is deterministic and reconstructed. 64-byte transaction record: magic u32, format u32, LSN u64, key A u64, value A u64, key B u64, value B u64, reserved u64+u32 zero, CRC32C u32. Both after-images recorded atomically as one logical record. Recovery validates CRC, contiguous LSN, pair invariants and exact transfer relative to replay state. Read-only inspection requires quiescent file; writable open exclusively flocks LOCK, replays complete suffix, truncates incomplete final record and fsyncs before new writes. Complete corrupt records fail closed. No client transaction ID/idempotence or detection of missing complete durable suffix without external oracle. Restart retains latest state only; old in-process snapshots do not survive restart.

## Checkpoint

Single writer pauses appends, copies latest published balances, writes checkpoint.tmp, fsyncs temp, atomically renames over data.rdb, fsyncs database directory, opens new append descriptor. Old WAL replaced only after new image is synced. Old in-memory version chains survive rotation for pinned snapshots. On reopen ignore stale temp, never silently fall back from corrupt data.rdb. Use an existing durable directory and filesystem with reliable atomic rename + fsync semantics. Periodic threshold N bounds final file after each completed checkpoint to base image + fewer than N records; transient overshoot <= batch size-1, temp image and old open inode add disk footprint. No background fuzzy checkpoint, page store or incremental checkpoint. No crash-consistent directory migration or backup yet.

## Run

```sh
python3 experiments/exp004/v2/run.py --writers 1,4,16 --readers 2 --ops 128 --hot 0,50 --checkpoints 0,256 --trials 3 --crash-check --out results/exp004-v2
```

Compare batch 1/0us and batch16/100us. Same seeds, different schedules/aborts, report successful commits/sec, conflict rate, sampled p99 (includes begin and queue wait), pair reads/sec and read p99 (excludes begin), fsync count for WAL batches only (excludes checkpoint and directory syncs), max accepted batch, checkpoint count, final file bytes. Timer includes checkpoints encountered before clients finish; final writer drain/last checkpoint can finish after timer, so not an end-to-end checkpoint throughput measure. No warmup; CI results exploratory. Use --data-dir on dedicated test volume, increase trials and ops; crash suite currently uses system temp volume. Metadata includes filesystem and source hashes. Different format and SI semantics mean absolute throughput is not directly comparable with EXP-004 v1.

Correctness: pinned old snapshot across many checkpoints; stale write rejection; final GC; restart LSN and append; exact final balances vs committed deltas; pair invariants under concurrent readers; independent Python format/replay oracle. Process SIGKILL before/within/after WAL write, after sync, after publish, during all checkpoint replacement stages, live service; exclusive open rejection and restart append after each. Injected sync error (before real fsync) verifies no ACK and fail-stop; corruption rejection. Sanitizers run separate matrices. SIGKILL retains OS page cache and does not model power loss; no claim of device-level durability. Need actual storage failure injection, power-loss testing, general transactions, indexing and integration with parallel execution before production claims.
