# EXP-004 v3 — general durable transactions

Ports v2 conservative single-writer hybrid MVCC to arbitrary write sets. Engine API (C++20, thread-confined noncopyable transaction handle):
```cpp
auto tx = engine.begin();
auto x = tx.read(17);
tx.write(17, x + 1);
tx.write(5, 42);
auto result = tx.commit(); // {ok, lsn}; conflict => {false, 0}
```
Explicit rollback or destruction of an open handle discards the private write set. Repeated writes replace the local value; reads check local writes first. Read-only commit returns {true,0}, no WAL. After commit/rollback handle cannot read/write/commit again. Engine must outlive handles; finish only after all handles are closed and clients joined. Currently preallocated 1..65536 integer keys, one mutable uint64 field per row, deterministic remaining payload. Any subset can be written (benchmark width 1..64); no insert/delete, predicates, indexes or SQL. No client transaction ID/idempotence or user-facing service.

First-committer-wins validates the entire write set against snapshot and keys accepted earlier in same batch. Rejected transactions have no partial effects. SI allows write skew (explicitly tested); not serializable. No changes to v2's conservative locking, fsync-before-publication, checkpoint rotation, GC, fail-stop I/O contract. On reopen fsync the recovered file even without a partial tail before exposing snapshots (complete unacknowledged writes may have survived in page cache).

## On-disk format v3 (incompatible with v2)

Checkpoint image: 32-byte header (magic, version=3, keys, base LSN, initial), one u64 per key, CRC32C. WAL frame: 24-byte header (magic u32, version u32, LSN u64, write count u32, CRC32C of first 20 bytes u32), sorted unique (key u64, value u64) entries, trailing CRC32C covering whole header and payload. Size 28+16*N bytes; count bounded by key count before allocation. Complete invalid header or frame fails closed, incomplete final header/payload ignored; header CRC protects length before treating an incomplete payload as torn tail. Replay applies write set only after whole frame validated. Reopen truncates exactly to validated byte offset, syncs file and directory. Checkpoint threshold counts commits, not bytes; transient WAL size depends on write width. Earlier formats rejected, no migration.

## Tests and measurement

```sh
python3 experiments/exp004/v3/run.py --writers 1,4,16 --width 1,4,16 --hot 0,50 --checkpoints 256 --ops 128 --trials 3 --crash-check --out results/exp004-v3
```
One out of 16 writer attempts deliberately rolls back; report explicit rollbacks separately, conflict rate excludes those. Writers increment randomly chosen distinct keys (hot fraction forces key zero), readers check repeatable snapshot across a yield. Exact committed per-key deltas, recovery state/LSN, GC, WAL size bound. Exact multi-key timestamp oracle with concurrent readers, read-own-writes, explicit/implicit rollback, conflict with partial overlap, read-only and closed handles, SI write skew, full-table write and restart. Independent decoder, 9 crash boundaries, live kill, exclusive lock, restart append, injected pre-fsync failure, CRC errors, 93 cuts through a four-key frame including empty/full, semantic duplicate key. TSan and ASan/UBSan separately. Process kill is not power failure.

Compare batch 1/0us with batch16/100us. Timer includes final checkpoint drain/GC, not initialization or recovery validation. Same seeded requests, differing schedules. Sampled successful commit p99 (queue and transaction time), no robust p99.9. WAL fsync count excludes checkpoint and startup syncs. Benchmark virtualized CI is exploratory; no production TPS or actual power-loss guarantee. Next: isolate reusable library and CLI, implement durable catalog/index and basic SQL; evaluate overlapping-write admission under equal load and background checkpoint separately. Keep v1/v2 immutable.
